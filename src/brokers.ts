import { setTimeout as sleep } from 'node:timers/promises';
import { Redis } from 'ioredis';
import { postgresBroker } from './postgres.js';
import { connect } from '@nats-io/transport-node';
import { AckPolicy, StorageType, jetstream, jetstreamManager, type JsMsg } from '@nats-io/jetstream';

export const batchSize = 10;
export type Target = 'postgres' | 'redis' | 'r1' | 'r3';
export type Handler = (messages: string[]) => () => void;

export interface Broker {
  details: object;
  counters?(): object;
  publish(payload: string): Promise<unknown>;
  close(): Promise<void>;
}

async function untilReady<T>(check: () => Promise<T>): Promise<T> {
  const end = performance.now() + 30_000;
  for (;;) {
    try {
      return await check();
    } catch (error) {
      if (performance.now() >= end) throw error;
      await sleep(250);
    }
  }
}

async function redisBroker(key: string, handle: Handler): Promise<Broker> {
  const publisher = new Redis({ host: 'redis', enableAutoPipelining: true });
  const reader = new Redis({ host: 'redis' });
  await publisher.xgroup('CREATE', key, 'chat', '0', 'MKSTREAM');
  let active = true;
  async function read() {
    while (active) {
      const result = await reader.xreadgroup('GROUP', 'chat', 'worker', 'COUNT', batchSize,
        'BLOCK', 100, 'STREAMS', key, '>');
      if (!result) continue;
      const entries = result[0][1];
      const done = handle(entries.map(([, fields]) => {
        if (fields?.[0] !== 'json') throw new Error('Missing Redis message body');
        return fields[1];
      }));
      const count = await reader.xack(key, 'chat', ...entries.map(([id]) => id));
      if (count !== entries.length) throw new Error('Incomplete XACK');
      done();
    }
  }
  const reading = read();
  return {
    details: { appendfsync: await publisher.config('GET', 'appendfsync') },
    publish: payload => publisher.xadd(key, '*', 'json', payload),
    async close() {
      active = false;
      await reading;
      await publisher.del(key);
      await Promise.all([reader.quit(), publisher.quit()]);
    }
  };
}

async function natsBroker(target: 'r1' | 'r3', stream: string, handle: Handler): Promise<Broker> {
  const servers = target === 'r3' ? 'r3a:4222' : 'r1:4222';
  const replicas = target === 'r3' ? 3 : 1;
  const publisher = await untilReady(() => connect({ servers, reconnect: false }));
  const reader = await connect({ servers, reconnect: false });
  const js = jetstream(publisher, { timeout: 15_000 });
  const manager = await untilReady(() => jetstreamManager(reader));
  const subject = 'chat.' + stream;
  await untilReady(() => manager.streams.add({
    name: stream, subjects: [subject], storage: StorageType.File, num_replicas: replicas
  }));
  await manager.consumers.add(stream, {
    durable_name: 'worker', ack_policy: AckPolicy.Explicit, max_ack_pending: batchSize, num_replicas: replicas
  });
  const consumer = await jetstream(reader).consumers.get(stream, 'worker');
  const details = await untilReady(async () => {
    const info = await manager.streams.info(stream);
    const worker = await consumer.info();
    for (const cluster of [info.cluster, worker.cluster]) {
      if (replicas > 1 && (!cluster?.leader || cluster.replicas?.filter(r => r.current).length !== replicas - 1)) {
        throw new Error('Waiting for current JetStream replicas');
      }
    }
    return { storage: info.config.storage, replicas: info.config.num_replicas,
      leader: info.cluster?.leader, consumerLeader: worker.cluster?.leader, connectedTo: servers };
  });

  // Group only messages already available in this event-loop turn. Never wait for a full pull batch.
  let queued: JsMsg[] = [];
  let processing = false;
  async function drain() {
    processing = true;
    while (queued.length) {
      const batch = queued.splice(0, batchSize);
      const done = handle(batch.map(m => m.string()));
      const confirmed = await Promise.all(batch.map(m => m.ackAck({ timeout: 15_000 })));
      if (confirmed.some(ok => !ok)) throw new Error('Missing JetStream consumer ACK');
      done();
    }
    processing = false;
  }
  const messages = await consumer.consume({
    max_messages: batchSize,
    callback(msg) {
      queued.push(msg);
      if (!processing) {
        processing = true;
        queueMicrotask(() => { void drain(); });
      }
    }
  });
  return {
    details,
    publish: payload => js.publish(subject, payload),
    async close() {
      await messages.close();
      await manager.streams.delete(stream);
      await Promise.all([reader.close(), publisher.close()]);
    }
  };
}

export function openBroker(target: Target, stream: string, handle: Handler) {
  if (target === 'postgres') return postgresBroker(handle, batchSize);
  return target === 'redis' ? redisBroker(stream, handle) : natsBroker(target, stream, handle);
}
