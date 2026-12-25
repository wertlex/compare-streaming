# Benchmark Redis Streams, NATS JetStream, and PostgreSQL for chat delivery

Maintain four reproducible configurations across three systems. Measure the sustained throughput of a single stream
or queue table and the time it takes a chat message to reach its handler. Write the load generator and handler in
TypeScript for Node.js. Run the entire workload, including the brokers and database, in Docker Compose.

## Configurations

| Run | Setup | Storage |
| --- | --- | --- |
| Redis | One Redis node, one stream | AOF enabled, `appendfsync everysec` |
| JetStream R1 | One NATS node, one stream | File storage, one replica |
| JetStream R3 | Three NATS nodes, one stream | File storage, three replicas, a separate volume per node |
| PostgreSQL | One PostgreSQL instance, one queue table | Logged table on a dedicated volume, `fsync`, `synchronous_commit`, and `full_page_writes` enabled |

Document persistence settings and what the publish acknowledgment guarantees for each configuration. Compare Redis,
R1, and PostgreSQL for single-node performance and R1 with R3 for the cost of replication on one machine.

## Why include PostgreSQL?

For small products that already use PostgreSQL as their primary database and expect modest traffic, a queue table
can avoid the need to operate a separate broker. An application can save a chat message and enqueue its delivery
in one transaction.
SQL makes it easy to browse pending rows in either direction and summarize the backlog by chat.

Polling, writes, and vacuuming compete with application queries for resources. For sustained high traffic, consider
a dedicated broker and measure the impact on the primary database before choosing a shared queue. Keep this
trade-off explicit in reports. The benchmark runs PostgreSQL in isolation and measures queue operations only.

## Workload

- Publish the same JSON chat messages on each bench. Target a serialized size of about 1 KiB. Include text, message,
  sender and chat IDs, and a creation timestamp. Represent attachments with URLs.
- Use one logical handler. Read up to ten messages at a time and hand off available messages immediately, including
  partial batches. Process independent messages with a maximum concurrency of ten.
- Use a Redis consumer group and a JetStream durable pull consumer. For PostgreSQL, batch pending writes without
  waiting to fill a batch. Poll the table without `LISTEN` or `NOTIFY` using `ORDER BY id LIMIT 10 FOR UPDATE SKIP LOCKED`.
  Wait 1 ms only after an empty poll.
- Acknowledge messages after identical processing. In PostgreSQL, hold the row locks through processing, delete
  the selected rows, and count completions only after `COMMIT`. Roll back on failure so the rows remain available.
  Run the baseline without artificial handler delays. The mobile network and upstream application are outside the test.

## Measurements

1. Increase the offered rate in steps. Find the highest tested rate at which the handler keeps up and acknowledges
   messages without a growing backlog across intervals. Record redeliveries separately from unique completions.
2. Measure end-to-end latency for each message from the start of publishing until handoff to the handler, including
   time spent waiting in the stream or queue. Use a shared monotonic clock. Also measure the time until the XADD
   reply, JetStream PubAck, or PostgreSQL INSERT acknowledgment after autocommit. Include any wait for the publisher
   connection in both metrics.
3. Compare latency at the same offered rates, from sparse traffic to near saturation. Record the actual send rate.
   Publish independently of consumption. Run configurations sequentially with the same data and client settings.
4. Warm up before each measurement window. Measure across many batches and repeat each load level several times.
   Report p50, p95 and p99 for both latency metrics. Pool samples or histograms for summaries and keep per-repeat
   measurements, counts and durations so that spikes and variability remain visible.

## Execution and deliverables

- Provide independent entry points for `npm run bench:redis`, `npm run bench:r1`, `npm run bench:r3`, and
  `npm run bench:postgres`. Keep the runnable code, deterministic load schedule, and pinned dependencies in the
  project for inspection and reproduction.
- Smoke-test all four configurations with `-- --smoke` before running the comparisons one at a time.
- Run on the user's Mac with Docker Desktop. Inspect the available CPU, RAM and disk space before the runs. Use the
  existing system settings. If resources are insufficient, identify the bottleneck and tell the user how much to add.
  The user makes any changes to Docker Desktop settings.
- Deliver reproduction commands and a report covering versions, resources, load parameters, durations, repeat counts,
  sustained throughput, latency percentiles at shared load levels and relative performance. All three NATS nodes share
  one Mac. Account for that when interpreting the results.
