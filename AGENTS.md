# Benchmark Redis Streams and NATS JetStream for chat delivery

Build two reproducible test benches. Measure the sustained throughput of a single stream and the time it takes a chat
message to reach its handler. Write the load generator and handler in TypeScript for Node.js. Run the entire workload,
including the brokers, in Docker Compose.

## Configurations

| Run | Broker | Storage |
| --- | --- | --- |
| Redis | One Redis node, one stream | AOF enabled, `appendfsync everysec` |
| JetStream R1 | One NATS node, one stream | File storage, one replica |
| JetStream R3 | Three NATS nodes, one stream | File storage, three replicas, a separate volume per node |

The inherited project's Redis persistence settings are unknown. Use AOF everysec for this experiment. Document the
persistence settings and what the publish acknowledgement guarantees for each configuration. Compare Redis with R1 for
single-node performance and R1 with R3 for the cost of replication on one machine.

## Workload

- Publish the same JSON chat messages on each bench. Target a serialized size of about 1 KiB. Include text, message,
  sender and chat IDs, and a creation timestamp. Represent attachments with URLs.
- Use one logical handler. Read up to ten messages at a time and hand off available messages immediately, including
  partial batches. Process independent messages with a maximum concurrency of ten.
- Use a Redis consumer group and a JetStream durable pull consumer. Acknowledge messages after identical processing.
  Run the baseline without artificial handler delays. The mobile network and upstream application are outside the test.

## Measurements

1. Increase the offered rate in steps. Find the highest tested rate at which the handler keeps up and acknowledges
   messages without a growing backlog across intervals. Record redeliveries separately from unique completions.
2. Measure end-to-end latency for each message from the start of publishing until handoff to the handler, including
   stream wait time. Use a shared monotonic clock. Also measure the time until the XADD reply or JetStream PubAck.
3. Compare latency at the same offered rates, from sparse traffic to near saturation. Record the actual send rate.
   Publish independently of consumption. Run configurations sequentially with the same data and client settings.
4. Warm up before each measurement window. Measure across many batches and repeat each load level several times.
   Report p50, p95 and p99 for both latency metrics. Pool samples or histograms for summaries and keep per-repeat
   measurements, counts and durations so that spikes and variability remain visible.

## Execution and deliverables

- Provide independent entry points: `npm run bench:redis`, `npm run bench:r1` and `npm run bench:r3`. Keep the runnable
  code, deterministic load schedule and pinned dependencies in the project for inspection and reproduction.
- Implement the program first and smoke-test all three configurations before running the comparisons one at a time.
- Run on the user's Mac with Docker Desktop. Inspect the available CPU, RAM and disk space before the runs. Use the
  existing system settings. If resources are insufficient, identify the bottleneck and tell the user how much to add.
  The user makes any changes to Docker Desktop settings.
- Deliver reproduction commands and a report covering versions, resources, load parameters, durations, repeat counts,
  sustained throughput, latency percentiles at shared load levels and relative performance. All three NATS nodes share
  one Mac. Account for that when interpreting the results.
