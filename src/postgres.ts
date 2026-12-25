import { setTimeout as sleep } from 'node:timers/promises';
import { Client, type QueryResult } from 'pg';
import type { Broker, Handler } from './brokers.js';

const idlePollMs = 1;
const connection = { host: 'postgres', user: 'postgres', password: 'local-bench', database: 'postgres' };

// The simple protocol returns one result per statement, even though @types/pg models a single result.
async function pair(client: Client, sql: string): Promise<[QueryResult, QueryResult]> {
  const result = await client.query(sql);
  if (!Array.isArray(result) || result.length !== 2) throw new Error('Expected two PostgreSQL results');
  return [result[0], result[1]];
}

export async function postgresBroker(handle: Handler, limit: number): Promise<Broker> {
  const publisher = new Client(connection);
  const reader = new Client(connection);
  await Promise.all([publisher.connect(), reader.connect()]);
  await publisher.query(`CREATE TABLE chat_queue (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    body text NOT NULL
  )`);
  const settings = await publisher.query(`SELECT name, setting FROM pg_settings
    WHERE name IN ('server_version', 'fsync', 'synchronous_commit', 'full_page_writes', 'wal_sync_method')`);
  const details = { idlePollMs, ...Object.fromEntries(settings.rows.map(row => [row.name, row.setting])) };

  let inserts = 0;
  let emptyPolls = 0;
  let pending: string[] = [];
  let writing = Promise.resolve();
  function publish(body: string) {
    // One writer. Coalesce only calls already due when the connection is free.
    if (!pending.length) {
      writing = writing.then(async () => {
        const batch = pending;
        pending = [];
        const result = await publisher.query('INSERT INTO chat_queue(body) SELECT unnest($1::text[])', [batch]);
        if (result.rowCount !== batch.length) throw new Error('Incomplete PostgreSQL insert');
        inserts++;
      });
    }
    pending.push(body);
    return writing;
  }

  let active = true;
  async function poll() {
    while (active) {
      try {
        const [, selected] = await pair(reader, `BEGIN;
          SELECT id, body FROM chat_queue ORDER BY id LIMIT ${limit} FOR UPDATE SKIP LOCKED`);
        if (!selected.rows.length) {
          await reader.query('COMMIT');
          emptyPolls++;
          await sleep(idlePollMs);
          continue;
        }
        const done = handle(selected.rows.map(row => row.body));
        // Only database-generated integer keys go into the multi-statement command.
        const ids = selected.rows.map(row => row.id);
        if (!ids.every(Number.isSafeInteger)) throw new Error('Invalid PostgreSQL queue key');
        const [deleted, commit] = await pair(reader, `DELETE FROM chat_queue WHERE id IN (${ids.join(',')}); COMMIT`);
        if (deleted.rowCount !== ids.length || commit.command !== 'COMMIT') throw new Error('Incomplete PostgreSQL ACK');
        done();
      } catch (error) {
        await reader.query('ROLLBACK');
        throw error;
      }
    }
  }
  const reading = poll();
  return {
    details, publish,
    counters() {
      const counts = { inserts, emptyPolls };
      inserts = emptyPolls = 0;
      return counts;
    },
    async close() {
      active = false;
      await reading;
      await writing;
      const result = await publisher.query('SELECT 1 FROM chat_queue LIMIT 1');
      if (result.rowCount) throw new Error('Undrained PostgreSQL queue');
      await publisher.query('DROP TABLE chat_queue');
      await Promise.all([reader.end(), publisher.end()]);
    }
  };
}
