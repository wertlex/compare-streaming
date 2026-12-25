import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const [target, option, rateList, ...extra] = process.argv.slice(2);
const services = { postgres: ['postgres'], redis: ['redis'], r1: ['r1'], r3: ['r3a', 'r3b', 'r3c'] };
const fixed = option === '--rates';
const rates = rateList?.split(',') ?? [];
const validRates = rates.length > 0 && new Set(rates).size === rates.length &&
  rates.every(rate => /^[1-9]\d*$/.test(rate) && Number(rate) <= 80000);
if (!Object.hasOwn(services, target) || extra.length ||
    (fixed ? !validRates : rateList !== undefined || (option !== undefined && option !== '--smoke'))) {
  throw new Error('Usage: node run.mjs postgres|redis|r1|r3 [--smoke | --rates 10000,50000]');
}
const mode = fixed ? 'fixed' : option ? 'smoke' : 'bench';
const stamp = new Date().toISOString().replaceAll(':', '-');
const dir = resolve('results', stamp + '-' + mode + '-' + target);
mkdirSync(dir, { recursive: true });
const project = 'chat-stream-' + target + '-' + Date.now() + '-' + process.pid;
const composeArgs = ['compose', '-p', project, '-f', 'compose.yml'];
const env = { ...process.env, RESULT_DIR: dir };
const compose = (...args) => execFileSync('docker', [...composeArgs, ...args], { stdio: 'inherit', env });
const capture = (...args) => execFileSync('docker', args, { encoding: 'utf8', env }).trim();

compose('build', 'client');
try {
  compose('up', '-d', '--wait', '--wait-timeout', '45', ...services[target]);
  const environment = {
    target, mode, started: new Date().toISOString(), compose: capture('compose', 'version', '--short'),
    engine: JSON.parse(capture('info', '--format',
      '{"cpus":{{.NCPU}},"memoryBytes":{{.MemTotal}},"architecture":"{{.Architecture}}","version":"{{.ServerVersion}}"}')),
    storage: capture(...composeArgs, 'exec', '-T', services[target][0], 'df', '-k',
      target === 'postgres' ? '/var/lib/postgresql/data' : '/data'),
    images: capture(...composeArgs, 'images', '--format', 'json')
  };
  writeFileSync(resolve(dir, 'environment.json'), JSON.stringify(environment, null, 2));
  compose('run', '--rm', '--no-deps', 'client', target, mode, ...(fixed ? [rateList] : []));
} catch (error) {
  compose('logs', '--tail', '30', ...services[target]);
  throw error;
} finally {
  compose('down', '--volumes');
}
console.log('Results in', dir);
