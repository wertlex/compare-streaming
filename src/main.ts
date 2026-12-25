import { createHistogram } from 'node:perf_hooks';
import { writeFileSync, renameSync } from 'node:fs';
import { openBroker, batchSize } from './brokers.js';
import { Window, percentiles, maxPendingPublishes, payloadBytes } from './measure.js';

const [target, mode, rateList] = process.argv.slice(2);
if (target !== 'postgres' && target !== 'redis' && target !== 'r1' && target !== 'r3') throw new Error('Unknown bench');
if (mode !== 'smoke' && mode !== 'bench' && mode !== 'fixed') throw new Error('Unknown mode');
const smoke = mode === 'smoke';
const rates = mode === 'fixed' ? rateList.split(',').map(Number) :
  smoke ? [50, 1000] : [50, 1000, 2500, 5000, 10000, 20000, 40000, 80000];
const settings = {
  rates,
  seconds: smoke ? 2 : 12, warmupSeconds: smoke ? 1 : 2, repeats: smoke ? 1 : 3,
  batchSize, maxPendingPublishes, payloadBytes
};
const runs = [];
const levels = [];
const started = new Date().toISOString();
let stableRate = 0;
let failedRate: number | null = null;
let streamNumber = 0;
const remainingRates = [...settings.rates];
let refinements = 0;
while (remainingRates.length) {
  const rate = remainingRates.shift()!;
  const delivery = createHistogram();
  const publication = createHistogram();
  const repeats = [];
  for (let repeat = 1; repeat <= settings.repeats; repeat++) {
    let active = new Window(rate, settings.warmupSeconds, 0);
    const broker = await openBroker(target, 'CHAT_' + ++streamNumber, messages => active.handle(messages));
    try {
      await active.run(broker);
      broker.counters?.(); // Discard warm-up counters.
      active = new Window(rate, settings.seconds, rate * settings.warmupSeconds);
      const result = await active.run(broker);
      repeats.push(result);
      runs.push({ repeat, broker: broker.details, counters: broker.counters?.(), ...result });
      delivery.add(active.delivery);
      publication.add(active.publication);
      console.log(target, rate, '#' + repeat, result.passed ? 'PASS' : 'LOAD LIMIT',
        Math.round(result.confirmedPerSec), 'confirmed/s, delivery p99', result.deliveryMs.p99, 'ms');
    } finally {
      await broker.close();
    }
  }
  const passed = repeats.every(r => r.passed);
  const confirmedPerSec = repeats.reduce((n, r) => n + r.confirmedPerSec, 0) / repeats.length;
  levels.push({ rate, passed, confirmedPerSec, samples: delivery.count,
    deliveryMs: percentiles(delivery), publishMs: percentiles(publication) });
  if (passed) stableRate = Math.max(stableRate, rate);
  else failedRate = failedRate === null ? rate : Math.min(failedRate, rate);
  if (mode === 'bench' && failedRate !== null) {
    // Narrow the first failing interval twice instead of continuing far into overload.
    remainingRates.length = 0;
    if (refinements < 2 && failedRate - stableRate > 1) {
      remainingRates.push(Math.floor((stableRate + failedRate) / 2));
      refinements++;
    }
  }
  const report = { target, mode, started, node: process.version, complete: remainingRates.length === 0,
    settings, stableRate, failedRate, levels, runs };
  writeFileSync('/results/result.tmp', JSON.stringify(report, null, 2));
  renameSync('/results/result.tmp', '/results/result.json');
}
