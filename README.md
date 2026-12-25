# Redis Streams, NATS JetStream, and PostgreSQL for chat delivery

> **Disclaimer**
>
> This benchmark doubles as an experiment in the very fashionable art of developing software without looking at the code.
>
> Okay, who am I kidding? I peek now and then. But I’m trying not to look scared and to do as little by hand as possible, just to see where this whole thing is headed.
>
> So use the results, the design decisions, and all that other important stuff at your own risk.

This benchmark measures how long a chat message takes to reach its handler from the start of publishing. It also finds the highest tested rate at which the handler keeps up and acknowledges messages. All four configurations use one publisher and one handler in Node.js.

[Latest results](#latest-results) · [Why PostgreSQL?](#why-postgresql) · [Full comparison](POSTGRES.md#sustained-throughput) · [Run the benchmark](#running-the-benchmark)

## Latest results

On December 25, 2026, Redis sustained the highest throughput and had the lowest p99 delivery latency at 10,000 messages/s. All four configurations ran sequentially on one Apple M2 Max Mac with Docker Desktop, including all three JetStream R3 nodes.

| Configuration | Sustained throughput (msg/s) | Delivery p50 (ms) | Delivery p95 (ms) | Delivery p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Redis Streams | 49,750 | 0.550 | 1.125 | 3.657 |
| JetStream R1 | 24,995 | 0.589 | 1.149 | 3.901 |
| PostgreSQL (polling) | 19,954 | 1.312 | 2.963 | 16.327 |
| JetStream R3 | 14,994 | 0.766 | 2.133 | 5.075 |

Throughput is the average confirmed rate at the highest load that [passed all three 12-second windows](#load-schedule-and-stability-criteria). **All latency columns use the same offered rate of 10,000 messages/s** and measure time from the start of publishing to handler handoff. In a [separate PostgreSQL repeat](POSTGRES.md#how-consistent-were-the-postgresql-results) at that rate, delivery p99 fell from 16.327 to 12.303 ms.

See [all tested rates](POSTGRES.md#all-tested-rates), [publish acknowledgment latency](POSTGRES.md#publish-acknowledgment-latency-at-shared-rates), and [raw measurements](results/). The [initial report](REPORT.md) and [repeat experiment](REPEAT.md) cover earlier runs without PostgreSQL.

## Why PostgreSQL?

I included PostgreSQL because it's already the primary database in most of the projects I have in mind. For a small product where traffic is modest and likely to stay that way, a queue table might be all you need. That's one less service to run.

The biggest convenience is **one transaction**. When someone sends a chat message, the application can save the message and enqueue it for delivery in the same transaction. Both writes commit together or both roll back. There's no gap where the message is saved but the application crashes before it can enqueue the delivery.

Then there's **SQL**. If the queue starts growing, you can look at the oldest pending messages, browse backward from the newest ones, or count how many are waiting for each chat. It's the same database and the same tools you already use. This benchmark deletes acknowledged rows, so those queries show the current backlog.

For sustained high traffic, I'd usually start with a dedicated broker. Polling, inserts, deletes, and vacuuming all compete with application queries for CPU and disk I/O. **This benchmark gives PostgreSQL its own instance.** Before putting that much traffic through your primary database, test the queue alongside your usual workload and check what happens to application latency.

## Running the benchmark

Run the command for your chosen configuration from the project root. The host needs Docker Compose, Node.js, and npm. The client image includes TypeScript and the project dependencies.

| Command | Configuration |
| --- | --- |
| `npm run bench:redis` | Redis with AOF and `appendfsync everysec` |
| `npm run bench:r1` | One NATS node with a file-backed stream |
| `npm run bench:r3` | Three NATS nodes with three replicas each of the stream and durable consumer |
| `npm run bench:postgres` | One PostgreSQL instance with WAL and a consumer that polls a queue table |

Append `-- --smoke` to any command for a quick check. To check types locally, run `npm ci` followed by `npm run check`. Run one configuration at a time when comparing results.

To repeat specific load levels, supply a comma-separated list of rates, for example `npm run bench:redis -- --rates 10000,50000`. The client tests each rate in the specified order with the usual warm-up, three repeats, and the same stability criteria. The results directory includes `fixed` in its name.

Each command builds the client from the lockfile, creates a separate Compose project with fresh volumes, and starts the selected services. When the run ends, Compose removes its containers, network, and volumes. Two files remain in `results/<timestamp>-<mode>-<configuration>/`.

- `environment.json` records the Docker version, VM resources, free space inside the VM, and broker image IDs.
- `result.json` contains the settings, individual measurements (`runs`), and pooled percentiles for each rate (`levels`). The benchmark updates this file after each load level and sets `complete` to true after the last one.

## What the benchmark measures

The publisher and handler share a monotonic clock in one process and use separate broker connections. The publisher builds a deterministic 1,024-byte JSON message and starts both timers immediately before calling the client. The delivery timer stops when the shared handler receives the message, before JSON parsing. The publish timer stops on the XADD reply, JetStream PubAck, or completion of the PostgreSQL INSERT in autocommit mode. Both histograms record microseconds. Reports show milliseconds.

The handler parses JSON, validates IDs, and counts each unique message. It makes no external calls and adds no artificial delays. Redis uses a blocking `XREADGROUP COUNT 10` and one XACK per batch. JetStream uses a durable pull consumer with a maximum of ten messages per pull and ten unacknowledged deliveries. The client hands off messages available in the current event loop turn and waits for JetStream acknowledgment replies (`ackAck`) in parallel for the batch. In both cases the client counts a message as processed once the server confirms the acknowledgment.

Redis uses AOF with `appendfsync everysec` and periodic RDB snapshots disabled. An XADD reply means Redis accepted the write. AOF synchronization runs on a separate schedule. [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

Both JetStream configurations explicitly set `sync_interval: 1s`. R1 stores the message in a local file-backed stream. R3 requires a quorum of replicas to accept the write before PubAck. With these settings, disk synchronization may finish after the reply. Before warm-up, the R3 client checks that both the stream and the consumer have a leader and two up-to-date followers. [JetStream replication](https://docs.nats.io/learn/clustering/replication-and-r3)

### How the PostgreSQL queue works

A regular `chat_queue` table stores the JSON string as `text` and uses a generated integer primary key to order reads. The publisher uses one connection. As soon as the connection is free, the publisher combines pending calls into one parameterized `INSERT … SELECT unnest($1::text[])`. It never waits for a full batch. Each message has its own publish start time, and all messages in the transaction share the same acknowledgment. Both latency metrics include time spent waiting for the connection.

A second connection polls the table without LISTEN or NOTIFY. Each transaction runs `SELECT … ORDER BY id LIMIT 10 FOR UPDATE SKIP LOCKED`. If the result is empty, the client ends the transaction and sets a 1 ms timer. This balances latency against database load when the queue is idle. If rows are available, the client passes them to the shared handler immediately. It then deletes those rows by key and waits for `COMMIT` before counting acknowledgments and polling again. A rollback leaves the rows available for another attempt. The table retains no history of acknowledged messages. [PostgreSQL row locking](https://www.postgresql.org/docs/17/sql-select.html#SQL-FOR-UPDATE-SHARE)

Both publishing and acknowledgment use `fsync`, `synchronous_commit`, and `full_page_writes`. A successful write response means PostgreSQL waited for a local WAL flush through the VM storage system. There are no replicas. [WAL settings](https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)

For each repeat, `broker` records the actual server settings. The fields `counters.inserts` and `counters.emptyPolls` count successful INSERT statements and empty polls during measurement and the subsequent drain. The `batches` field counts nonempty reads. The client checks that the queue is empty before dropping the table.

## Load schedule and stability criteria

Each repeat starts with a fresh stream and consumer or a fresh queue table. The client warms up for two seconds at the offered rate, waits for all acknowledgments, then opens a 12-second measurement window. Each rate gets three repeats. Smoke tests run each of two rates once, with one second of warm-up and two seconds of measurement.

The publisher schedules evenly spaced sends against absolute deadlines, independently of consumption. Node.js may issue several publishes in one tick. Up to 256 publishes can await acknowledgment at once. The publisher skips slots when it reaches that limit. The `skipped` count also includes slots the generator could not serve before the window closed. The client records the actual send rate separately. Time spent waiting for a tick before the publish call falls outside the delivery timer.

The main schedule tests 50, 1,000, 2,500, 5,000, 10,000, 20,000, 40,000, and 80,000 messages/s. After the first failure, the client tests the midpoint between the highest passing and lowest failing rates, updates the interval, and tests its midpoint once more. The code defines the test order. Scheduling, disk activity, and leader placement can affect the results.

A rate passes if **all three repeats** meet every condition below.

- The client sends and confirms at least 99% of the planned messages within the window.
- The final backlog is at most 20 ms of offered traffic or one batch, whichever is larger.
- The slope of a line fitted to one-second backlog samples is at most 0.2% of the offered rate or one message per second, whichever is larger. The backlog includes messages from the start of publishing until the server confirms processing.

After the window closes, the client waits for every sent message to complete. Both histograms include all sent messages. Throughput excludes processing confirmed after the window closes. Summary percentiles use the pooled histograms from all three repeats.

## Code and reports

The [four entry points](package.json) call the [Compose launcher](run.mjs). The [experiment schedule](src/main.ts) defines load levels, warm-up, and repeats. The [measurement code](src/measure.ts) defines the payload, timers, backlog tracking, and stability criteria. The adapters implement [Redis and JetStream](src/brokers.ts) and [PostgreSQL](src/postgres.ts) operations. The [Compose file](compose.yml) defines the topology.

To generate summary tables, pass completed run directories to `node compare.mjs` in the order Redis, R1, R3, PostgreSQL. Omit the fourth directory for earlier runs. This example uses the first series.

```sh
node compare.mjs results/2026-12-15T13-21-00.171Z-bench-redis \
  results/2026-12-15T13-28-29.852Z-bench-r1 \
  results/2026-12-15T13-35-07.630Z-bench-r3
```
