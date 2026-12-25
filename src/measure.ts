import { createHistogram, performance, type RecordableHistogram } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { batchSize, type Broker } from './brokers.js';

export const maxPendingPublishes = 256;
export const payloadBytes = 1024;

function payload(id: number) {
  const message = {
    id, senderId: id % 8192, chatId: id % 1024, createdAt: 1760000000000 + id,
    attachment: 'https://chat.example/attachments/photo.jpg', text: 'Are we still meeting today?'
  };
  const padding = payloadBytes - Buffer.byteLength(JSON.stringify(message));
  message.text += ' '.repeat(padding);
  return JSON.stringify(message);
}

export function percentiles(histogram: RecordableHistogram) {
  if (!histogram.count) throw new Error('Empty latency histogram');
  return {
    p50: histogram.percentile(50) / 1000, p95: histogram.percentile(95) / 1000,
    p99: histogram.percentile(99) / 1000
  };
}

function recordMs(histogram: RecordableHistogram, elapsed: number) {
  histogram.record(Math.max(1, Math.round(elapsed * 1000)));
}

function backlogSlope(values: number[]) {
  // Least-squares slope of one-second backlog samples (messages/second).
  const center = (values.length - 1) / 2;
  const numerator = values.reduce((sum, value, i) => sum + (i - center) * value, 0);
  const denominator = values.reduce((sum, _, i) => sum + (i - center) ** 2, 0);
  return denominator ? numerator / denominator : 0;
}

export class Window {
  readonly delivery = createHistogram();
  readonly publication = createHistogram();
  private starts: Float64Array;
  private seen: Uint8Array;
  private completed: Uint8Array;
  private seconds: { sent: number; confirmed: number }[];
  private pending = 0;
  private sent = 0;
  private confirmed = 0;
  private duplicates = 0;
  private batches = 0;
  private start = 0;
  private lastConfirmation = 0;

  constructor(readonly rate: number, readonly duration: number, readonly baseId: number) {
    this.starts = new Float64Array(rate * duration);
    this.seen = new Uint8Array(this.starts.length);
    this.completed = new Uint8Array(this.starts.length);
    this.seconds = Array.from({ length: duration }, () => ({ sent: 0, confirmed: 0 }));
  }

  private interval(now: number) {
    return this.seconds[Math.floor((now - this.start) / 1000)];
  }

  handle(messages: string[]) {
    const received = performance.now();
    if (!messages.length || messages.length > batchSize) throw new Error('Invalid batch size');
    this.batches++;
    const indices = messages.map(body => {
      const msg = JSON.parse(body);
      const i = msg.id - this.baseId;
      if (!Number.isInteger(i) || !this.starts[i] || msg.chatId !== msg.id % 1024) {
        throw new Error('Unexpected chat message');
      }
      if (this.seen[i]) this.duplicates++;
      else recordMs(this.delivery, received - this.starts[i]);
      this.seen[i] = 1;
      return i;
    });
    return () => {
      this.lastConfirmation = performance.now();
      const bin = this.interval(this.lastConfirmation);
      for (const i of indices) {
        if (this.completed[i]) continue;
        this.completed[i] = 1;
        this.confirmed++;
        if (bin) bin.confirmed++;
      }
    };
  }

  async run(broker: Broker) {
    const total = this.starts.length;
    this.start = performance.now();
    const end = this.start + 1000 * this.duration;
    let slot = 0;
    while (slot < total && performance.now() < end) {
      // Absolute deadlines avoid accumulating timer drift. A delayed tick may issue several due messages.
      const due = Math.min(total, 1 + Math.floor((performance.now() - this.start) * this.rate / 1000));
      for (; slot < due; slot++) {
        if (this.pending >= maxPendingPublishes) continue;
        const body = payload(this.baseId + slot);
        const now = performance.now();
        const bin = this.interval(now);
        if (!bin) break;
        this.starts[slot] = now;
        bin.sent++;
        this.sent++;
        this.pending++;
        void broker.publish(body).then(() => {
          recordMs(this.publication, performance.now() - now);
          this.pending--;
        });
      }
      const next = Math.min(end, this.start + slot * 1000 / this.rate);
      await sleep(Math.max(1, next - performance.now()));
    }
    // Drain outside the throughput window, retaining the latency of every issued message.
    while (performance.now() < end || this.pending || this.confirmed !== this.sent) {
      if (performance.now() > end + 120_000) {
        throw new Error('Drain timed out: sent=' + this.sent + ', confirmed=' + this.confirmed);
      }
      await sleep(2);
    }
    if (this.delivery.count !== this.sent || this.publication.count !== this.sent) throw new Error('Missing samples');
    let backlog = 0;
    const intervals = this.seconds.map(bin => {
      backlog += bin.sent - bin.confirmed;
      return { ...bin, backlog };
    });
    const inWindow = this.confirmed - backlog;
    const slope = backlogSlope(intervals.map(i => i.backlog));
    const passed = this.sent >= total * 0.99 && inWindow >= total * 0.99 &&
      backlog <= Math.max(batchSize, this.rate * 0.02) && slope <= Math.max(1, this.rate * 0.002);
    return {
      rate: this.rate, seconds: this.duration, sent: this.sent, skipped: total - this.sent,
      uniqueConfirmed: this.confirmed, duplicates: this.duplicates, batches: this.batches,
      sentPerSec: this.sent / this.duration, confirmedPerSec: inWindow / this.duration,
      drainMs: Math.max(0, this.lastConfirmation - end), intervals, backlogSlope: slope,
      deliveryMs: percentiles(this.delivery), publishMs: percentiles(this.publication), passed
    };
  }
}
