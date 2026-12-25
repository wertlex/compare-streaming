import { readFileSync } from 'node:fs';
import { join, relative } from 'node:path';

const directories = process.argv.slice(2);
if (directories.length !== 3 && directories.length !== 4) {
  throw new Error('Usage: node compare.mjs <redis directory> <r1 directory> <r3 directory> [postgres directory]');
}
const read = (dir, filename) => JSON.parse(readFileSync(join(dir, filename), 'utf8'));
const targets = ['redis', 'r1', 'r3', 'postgres'];
const labels = ['Redis', 'JetStream R1', 'JetStream R3', 'PostgreSQL'].slice(0, directories.length);
const series = directories.map((dir, index) => {
  const data = read(dir, 'result.json');
  if (data.target !== targets[index] || !data.complete || data.mode !== 'bench') {
    throw new Error('Expected completed ' + targets[index] + ' benchmark in ' + dir);
  }
  for (const level of data.levels) {
    const repeats = data.runs.filter(r => r.rate === level.rate);
    if (repeats.length !== data.settings.repeats || level.samples !== repeats.reduce((n, r) => n + r.sent, 0) ||
        level.passed !== repeats.every(r => r.passed)) {
      throw new Error('Inconsistent repeat or sample count at ' + level.rate + ' in ' + dir);
    }
    for (const r of repeats) {
      const inWindow = r.intervals.reduce((s, i) => s + i.confirmed, 0);
      if (r.seconds !== data.settings.seconds || r.intervals.length !== r.seconds ||
          r.sent !== r.uniqueConfirmed || r.sent + r.skipped !== r.rate * r.seconds ||
          r.sent !== r.intervals.reduce((s, i) => s + i.sent, 0) ||
          inWindow / r.seconds !== r.confirmedPerSec || inWindow + r.intervals.at(-1).backlog !== r.sent ||
          r.sent + r.duplicates > r.batches * data.settings.batchSize) {
        throw new Error('Inconsistent message counts in ' + dir);
      }
    }
  }
  return data;
});
if (series.some(s => JSON.stringify(s.settings) !== JSON.stringify(series[0].settings))) {
  throw new Error('Different load settings across runs');
}

const fmt = (n, decimals = 0) => n.toLocaleString('en-US', {
  minimumFractionDigits: decimals, maximumFractionDigits: decimals
});
const latency = hist => [hist.p50, hist.p95, hist.p99].map(v => fmt(v, 3)).join(' / ');
function table(headers, rows) {
  console.log('| ' + headers.join(' | ') + ' |');
  console.log('| ' + headers.map(() => '---').join(' | ') + ' |');
  for (const row of rows) console.log('| ' + row.join(' | ') + ' |');
  console.log();
}

console.log('## Sustained throughput\n');
table(['Configuration', 'Highest passing rate (msg/s)', 'Confirmed at that rate (msg/s)', 'Lowest failing rate (msg/s)'],
  series.map((s, i) => {
    const best = s.levels.find(l => l.rate === s.stableRate);
    return [labels[i], fmt(s.stableRate), best ? fmt(best.confirmedPerSec, 1) : '—',
      s.failedRate === null ? '—' : fmt(s.failedRate)];
  }));

console.log('## Delivery latency at shared rates\n');
console.log('Each cell shows p50 / p95 / p99 in milliseconds. Only rates that all configurations sustained are shown.\n');
const common = series[0].levels.filter(l => series.every(s => s.levels.some(v => v.rate === l.rate && v.passed)))
  .sort((a, b) => a.rate - b.rate);
table(['Offered (msg/s)', ...labels], common.map(({ rate }) =>
  [fmt(rate), ...series.map(s => latency(s.levels.find(l => l.rate === rate).deliveryMs))]));

console.log('## Publish acknowledgment latency at shared rates\n');
console.log('Each cell shows p50 / p95 / p99 in milliseconds.\n');
table(['Offered (msg/s)', ...labels], common.map(({ rate }) =>
  [fmt(rate), ...series.map(s => latency(s.levels.find(l => l.rate === rate).publishMs))]));

console.log('## All tested rates\n');
console.log('Rates are averages across repeats. Percentiles use pooled histograms for all messages sent at each rate.\n');
series.forEach((s, i) => {
  console.log('### ' + labels[i] + '\n');
  const dir = relative('.', directories[i]);
  console.log('[Per-repeat measurements](' + dir + '/result.json) · [Environment](' + dir + '/environment.json)\n');
  table(['Offered (msg/s)', 'Sent (msg/s)', 'Confirmed in window (msg/s)', 'Samples', 'Delivery p50/p95/p99 (ms)',
    'Publish ack p50/p95/p99 (ms)', 'Repeats passed'], [...s.levels].sort((a, b) => a.rate - b.rate).map(l => {
    const runs = s.runs.filter(r => r.rate === l.rate);
    const sentPerSec = l.samples / (s.settings.seconds * runs.length);
    return [fmt(l.rate), fmt(sentPerSec, 1), fmt(l.confirmedPerSec, 1), fmt(l.samples),
      latency(l.deliveryMs), latency(l.publishMs), runs.filter(r => r.passed).length + '/' + runs.length];
  }));
  if (s.target === 'postgres') {
    console.log('Poll counts include the time spent draining the queue after each window. Average batch sizes cover all three repeats.\n');
    table(['Offered (msg/s)', 'Rows per INSERT', 'Rows per nonempty poll', 'Empty polls', 'Share of empty polls'],
      [...s.levels].sort((a, b) => a.rate - b.rate).map(l => {
        const runs = s.runs.filter(r => r.rate === l.rate);
        const sum = f => runs.reduce((n, r) => n + f(r), 0);
        const empty = sum(r => r.counters.emptyPolls);
        const batches = sum(r => r.batches);
        return [fmt(l.rate), fmt(l.samples / sum(r => r.counters.inserts), 2),
          fmt((l.samples + sum(r => r.duplicates)) / batches, 2), fmt(empty), fmt(100 * empty / (empty + batches), 1) + '%'];
      }));
  }
});
