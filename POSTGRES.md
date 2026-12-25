# PostgreSQL as a chat queue compared with Redis Streams and NATS JetStream

**PostgreSQL sustained 20,000 messages/s with table polling in all three windows.** The handler confirmed an average of 19,954 messages/s. At their highest passing rates, Redis confirmed 2.49 times as many messages per second as PostgreSQL and JetStream R1 confirmed 1.25 times as many. PostgreSQL outperformed JetStream R3 by 33%, though PostgreSQL ran without replication. Redis handled about twice the throughput of R1. Moving from R1 to R3 reduced measured throughput by 40%.

**At 25,000 messages/s, the PostgreSQL average masks a failed window.** The first repeat ended with 5,466 unconfirmed messages against a limit of 500. The other two ended with 54 and 26. Delivery p99 was 228.6, 37.8, and 34.6 ms across the three repeats. JetStream R1 passed all three repeats with a pooled p99 of 8.25 ms. At 40,000 messages/s, PostgreSQL publish acknowledgment p99 was still only 2.46 ms while delivery p99 reached 23.48 seconds. Measuring INSERT latency alone misses the time messages spend waiting for the handler.

**Polling has a steady cost under light traffic.** At 50 messages/s, PostgreSQL handled 20,853 empty polls in 36 seconds, about 579 per second. The handler received each of the 1,800 messages individually, with median delivery latency of 2.17 ms. At 20,000 messages/s, nonempty reads averaged 9.34 messages out of a possible ten, and each INSERT averaged 20.84 rows. These results apply to a publisher that batches pending writes. Committing each message separately would change the database workload.

Across 108 measurement windows in the main series, the client sent and confirmed **21,726,312 messages**, including those processed while draining the queue. No redeliveries were recorded. The PostgreSQL follow-up covered another 1,613,960 messages with no redeliveries. A separate rollback test used 13 rows. After acknowledging the first ten, the handler deliberately failed while processing the remaining three. Another connection was able to lock all three rows for retry. The experiment did not test automatic restart after a failure.

## How consistent were the PostgreSQL results?

At **10,000 messages/s**, delivery p99 was 3.66 ms for Redis, 3.90 ms for R1, 5.08 ms for R3, and 16.33 ms for PostgreSQL. PostgreSQL delivery p95 was 2.96 ms. To check variability after the main series, we started PostgreSQL on a fresh volume with the same settings. We repeated 10,000 and 20,000 messages/s and then tested 15,000 for comparison with R3. All nine additional windows passed. [Follow-up measurements](results/2026-12-25T11-46-26.424Z-fixed-postgres/result.json) · [Environment](results/2026-12-25T11-46-26.424Z-fixed-postgres/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed (msg/s) | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Delivery p99 by window (ms) |
| --- | --- | --- | --- | --- | --- |
| 10,000 | 9,995.0 | 9,993.6 | 1.586 / 3.243 / 12.303 | 0.478 / 0.727 / 7.907 | 8.107 / 14.671 / 14.471 |
| 20,000 | 19,871.2 | 19,869.2 | 1.177 / 2.979 / 17.503 | 0.418 / 0.666 / 7.087 | 17.119 / 12.711 / 25.839 |
| 15,000 | 14,966.1 | 14,963.9 | 1.268 / 2.663 / 8.783 | 0.459 / 0.690 / 1.985 | 10.487 / 16.895 / 3.991 |

At 15,000 messages/s, PostgreSQL delivery p99 was 8.78 ms compared with 13.25 ms for R3 in the main series. At 20,000 messages/s in the main series, PostgreSQL recorded 4.70 ms, Redis 4.44 ms, and R1 5.99 ms. When we repeated that rate with PostgreSQL, p99 rose to 17.50 ms even though the median moved only from 1.15 to 1.18 ms. These measurements do not isolate the cause of the variation. **With these settings, PostgreSQL could not consistently meet a 10 ms p99 delivery target at 10,000–20,000 messages/s.**

## Methodology

The tests ran on December 25, 2026, on one Apple M2 Max Mac with 12 cores, 32 GiB of RAM, and macOS 26.7.3. Docker Desktop 4.103.0 used Engine 29.10.2 and Compose 5.8.1 on Linux arm64. The VM had 12 CPUs and 7.75 GiB of memory. Before testing, the Mac had 192 GiB free and the VM file system reported 833 GiB free. Docker Desktop settings stayed unchanged. A PostgreSQL instance and a scheduler from another project continued running in the background. A snapshot before testing showed combined usage of about 166 MiB and less than 0.1% CPU.

The shared client used Node.js 24.24.0, pg 8.23.0, ioredis 6.2.0, and NATS libraries 3.5.0. Each configuration ran in a separate Compose project with fresh volumes. All four passed smoke tests at 50 and 1,000 messages/s. The full benchmarks then ran sequentially in the order PostgreSQL, Redis, JetStream R1, and JetStream R3.

Each rate had three repeats. Each repeat started with a fresh table or stream, followed by two seconds of warm-up, a queue drain, and 12 seconds of measurement. The publisher sent the same 1,024-byte JSON messages independently of the handler, with at most 256 publishes awaiting replies. The handler accepted up to ten messages at once, parsed the JSON, and checked IDs without artificial delays. Both timers started before the publish call. One stopped at handoff to the handler and the other when the publisher received a reply. The intervals overlap, so their durations cannot be added.

To pass a rate, the client had to send and confirm at least 99% of planned messages within each of the three windows. The final backlog limit was 20 ms of offered traffic or ten messages, whichever was larger. The backlog slope across one-second samples could reach 0.2% of the offered rate or one message per second, whichever was larger. Throughput excludes acknowledgments after the window closed. Pooled latency histograms include all sent messages. The reported limit is the highest rate sustained in these short windows. Long-term effects of retaining history, vacuuming the table, and checkpointing require a separate test. [Full methodology](README.md)

### Acknowledgment semantics

| Configuration | What the publish acknowledgment confirms | When processing counts as confirmed |
| --- | --- | --- |
| PostgreSQL 17.12 | INSERT committed automatically after a local WAL flush using `fdatasync`. The server enables `fsync`, `synchronous_commit`, and `full_page_writes` | After DELETE by key and the COMMIT reply |
| Redis 8.12.1 | One node accepted XADD. AOF sync follows the `everysec` schedule | After XACK for the entire batch |
| NATS 2.14.7 R1 | PubAck from a file-backed stream on one node with a one-second sync interval | After `ackAck` replies for every message |
| NATS 2.14.7 R3 | PubAck after quorum acceptance with a one-second sync interval | After `ackAck` replies from the replicated consumer |

The PostgreSQL publisher combines calls that arrive while the connection is busy into one INSERT. It never waits to fill a batch. The consumer locks up to ten rows in key order with `FOR UPDATE SKIP LOCKED` and waits 1 ms only after an empty poll. Processing costs include deleting the rows. Redis and JetStream retain acknowledged entries in the stream until the repeat ends. PostgreSQL waits for a WAL flush on every write transaction. The other two systems can finish synchronization after replying. The comparison reflects these differences as well as client library behavior. All three R3 nodes and their separate volumes shared one Mac, so the results include contention for the same disk and CPUs without network traffic between machines.

## Sustained throughput

| Configuration | Highest passing rate (msg/s) | Confirmed at that rate (msg/s) | Lowest failing rate (msg/s) |
| --- | --- | --- | --- |
| Redis | 50,000 | 49,750.0 | 60,000 |
| JetStream R1 | 25,000 | 24,995.4 | 30,000 |
| JetStream R3 | 15,000 | 14,994.3 | 17,500 |
| PostgreSQL | 20,000 | 19,953.8 | 25,000 |

## Delivery latency at shared rates

Each cell shows p50 / p95 / p99 in milliseconds. Only rates that all configurations sustained are shown.

| Offered (msg/s) | Redis | JetStream R1 | JetStream R3 | PostgreSQL |
| --- | --- | --- | --- | --- |
| 50 | 1.155 / 2.017 / 3.179 | 1.195 / 2.091 / 2.905 | 2.679 / 4.303 / 6.775 | 2.169 / 3.547 / 4.379 |
| 1,000 | 0.427 / 1.072 / 1.898 | 0.422 / 0.892 / 1.589 | 0.520 / 0.669 / 1.232 | 1.575 / 2.607 / 3.477 |
| 2,500 | 0.522 / 1.105 / 2.187 | 0.418 / 0.985 / 2.933 | 0.581 / 0.741 / 1.583 | 0.852 / 2.199 / 8.303 |
| 5,000 | 0.554 / 1.264 / 2.601 | 0.467 / 1.014 / 3.395 | 0.662 / 1.146 / 2.695 | 1.517 / 3.133 / 8.527 |
| 10,000 | 0.550 / 1.125 / 3.657 | 0.589 / 1.149 / 3.901 | 0.766 / 2.133 / 5.075 | 1.312 / 2.963 / 16.327 |

## Publish acknowledgment latency at shared rates

Each cell shows p50 / p95 / p99 in milliseconds.

| Offered (msg/s) | Redis | JetStream R1 | JetStream R3 | PostgreSQL |
| --- | --- | --- | --- | --- |
| 50 | 1.411 / 2.435 / 3.699 | 1.068 / 1.907 / 2.649 | 1.918 / 3.195 / 5.095 | 1.589 / 2.289 / 2.737 |
| 1,000 | 0.346 / 0.800 / 1.498 | 0.354 / 0.720 / 1.366 | 0.352 / 0.446 / 0.618 | 0.343 / 1.113 / 1.858 |
| 2,500 | 0.328 / 0.776 / 1.570 | 0.354 / 0.908 / 2.615 | 0.380 / 0.490 / 0.971 | 0.344 / 1.022 / 4.119 |
| 5,000 | 0.342 / 0.849 / 1.822 | 0.377 / 0.727 / 2.091 | 0.445 / 0.616 / 1.633 | 0.430 / 1.184 / 4.779 |
| 10,000 | 0.322 / 0.549 / 1.826 | 0.366 / 0.644 / 1.781 | 0.459 / 0.764 / 2.519 | 0.454 / 0.731 / 10.863 |

## All tested rates

Rates are averages across repeats. Percentiles use pooled histograms for all messages sent at each rate.

### Redis

[Per-repeat measurements](results/2026-12-25T11-26-11.082Z-bench-redis/result.json) · [Environment](results/2026-12-25T11-26-11.082Z-bench-redis/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 1.155 / 2.017 / 3.179 | 1.411 / 2.435 / 3.699 | 3/3 |
| 1,000 | 1,000.0 | 999.9 | 35,999 | 0.427 / 1.072 / 1.898 | 0.346 / 0.800 / 1.498 | 3/3 |
| 2,500 | 2,499.9 | 2,499.7 | 89,995 | 0.522 / 1.105 / 2.187 | 0.328 / 0.776 / 1.570 | 3/3 |
| 5,000 | 4,999.5 | 4,999.5 | 179,981 | 0.554 / 1.264 / 2.601 | 0.342 / 0.849 / 1.822 | 3/3 |
| 10,000 | 9,999.7 | 9,998.9 | 359,989 | 0.550 / 1.125 / 3.657 | 0.322 / 0.549 / 1.826 | 3/3 |
| 20,000 | 19,998.9 | 19,997.5 | 719,960 | 0.601 / 1.187 / 4.435 | 0.300 / 0.456 / 2.059 | 3/3 |
| 40,000 | 39,905.8 | 39,899.5 | 1,436,608 | 0.861 / 2.827 / 5.039 | 0.305 / 0.593 / 2.763 | 3/3 |
| 50,000 | 49,762.5 | 49,750.0 | 1,791,451 | 1.091 / 4.631 / 6.555 | 0.314 / 0.756 / 2.785 | 3/3 |
| 60,000 | 59,602.9 | 53,949.6 | 2,145,704 | 638.975 / 1,160.191 / 1,231.871 | 0.381 / 0.675 / 2.903 | 0/3 |
| 80,000 | 78,792.6 | 47,518.2 | 2,836,534 | 3,885.055 / 5,652.479 / 5,939.199 | 0.465 / 1.169 / 3.301 | 0/3 |

### JetStream R1

[Per-repeat measurements](results/2026-12-25T11-33-43.969Z-bench-r1/result.json) · [Environment](results/2026-12-25T11-33-43.969Z-bench-r1/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 1.195 / 2.091 / 2.905 | 1.068 / 1.907 / 2.649 | 3/3 |
| 1,000 | 999.9 | 999.9 | 35,998 | 0.422 / 0.892 / 1.589 | 0.354 / 0.720 / 1.366 | 3/3 |
| 2,500 | 2,499.9 | 2,499.7 | 89,996 | 0.418 / 0.985 / 2.933 | 0.354 / 0.908 / 2.615 | 3/3 |
| 5,000 | 4,999.7 | 4,999.3 | 179,990 | 0.467 / 1.014 / 3.395 | 0.377 / 0.727 / 2.091 | 3/3 |
| 10,000 | 9,999.3 | 9,998.2 | 359,973 | 0.589 / 1.149 / 3.901 | 0.366 / 0.644 / 1.781 | 3/3 |
| 20,000 | 19,997.6 | 19,997.3 | 719,915 | 0.741 / 2.463 / 5.991 | 0.328 / 0.638 / 2.311 | 3/3 |
| 25,000 | 24,998.4 | 24,995.4 | 899,943 | 0.702 / 6.179 / 8.247 | 0.363 / 0.788 / 2.847 | 3/3 |
| 30,000 | 29,991.7 | 29,832.7 | 1,079,700 | 32.271 / 90.623 / 113.471 | 0.375 / 1.106 / 3.063 | 0/3 |
| 40,000 | 39,979.4 | 25,510.2 | 1,439,259 | 3,377.151 / 4,607.999 / 4,669.439 | 0.430 / 1.848 / 3.765 | 0/3 |

### JetStream R3

[Per-repeat measurements](results/2026-12-25T11-40-21.713Z-bench-r3/result.json) · [Environment](results/2026-12-25T11-40-21.713Z-bench-r3/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 2.679 / 4.303 / 6.775 | 1.918 / 3.195 / 5.095 | 3/3 |
| 1,000 | 999.9 | 999.9 | 35,997 | 0.520 / 0.669 / 1.232 | 0.352 / 0.446 / 0.618 | 3/3 |
| 2,500 | 2,499.9 | 2,499.8 | 89,997 | 0.581 / 0.741 / 1.583 | 0.380 / 0.490 / 0.971 | 3/3 |
| 5,000 | 4,999.7 | 4,999.3 | 179,990 | 0.662 / 1.146 / 2.695 | 0.445 / 0.616 / 1.633 | 3/3 |
| 10,000 | 9,999.5 | 9,997.8 | 359,982 | 0.766 / 2.133 / 5.075 | 0.459 / 0.764 / 2.519 | 3/3 |
| 15,000 | 14,998.3 | 14,994.3 | 539,940 | 1.561 / 8.807 / 13.247 | 0.598 / 1.156 / 3.369 | 3/3 |
| 17,500 | 17,499.4 | 16,271.7 | 629,977 | 324.607 / 1,260.543 / 1,356.799 | 0.639 / 1.288 / 3.431 | 1/3 |
| 20,000 | 19,979.2 | 16,498.9 | 719,250 | 985.087 / 3,571.711 / 3,848.191 | 0.692 / 1.546 / 3.815 | 0/3 |

### PostgreSQL

[Per-repeat measurements](results/2026-12-25T11-18-32.450Z-bench-postgres/result.json) · [Environment](results/2026-12-25T11-18-32.450Z-bench-postgres/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 2.169 / 3.547 / 4.379 | 1.589 / 2.289 / 2.737 | 3/3 |
| 1,000 | 1,000.0 | 999.8 | 36,000 | 1.575 / 2.607 / 3.477 | 0.343 / 1.113 / 1.858 | 3/3 |
| 2,500 | 2,498.0 | 2,497.6 | 89,929 | 0.852 / 2.199 / 8.303 | 0.344 / 1.022 / 4.119 | 3/3 |
| 5,000 | 4,999.9 | 4,998.9 | 179,998 | 1.517 / 3.133 / 8.527 | 0.430 / 1.184 / 4.779 | 3/3 |
| 10,000 | 9,997.2 | 9,993.3 | 359,900 | 1.312 / 2.963 / 16.327 | 0.454 / 0.731 / 10.863 | 3/3 |
| 20,000 | 19,957.1 | 19,953.8 | 718,456 | 1.153 / 2.373 / 4.695 | 0.413 / 0.622 / 1.385 | 3/3 |
| 25,000 | 24,857.1 | 24,703.0 | 894,855 | 1.330 / 11.055 / 207.487 | 0.400 / 0.627 / 2.701 | 2/3 |
| 30,000 | 29,804.6 | 25,405.8 | 1,072,964 | 122.111 / 3,500.031 / 4,755.455 | 0.438 / 0.739 / 3.917 | 0/3 |
| 40,000 | 39,191.2 | 18,626.5 | 1,410,882 | 6,631.423 / 20,348.927 / 23,478.271 | 0.500 / 0.763 / 2.457 | 0/3 |

Poll counts include the time spent draining the queue after each window. Average batch sizes cover all three repeats.

| Offered (msg/s) | Rows per INSERT | Rows per nonempty poll | Empty polls | Share of empty polls |
| --- | --- | --- | --- | --- |
| 50 | 1.00 | 1.00 | 20,853 | 92.1% |
| 1,000 | 1.68 | 1.72 | 15,542 | 42.5% |
| 2,500 | 2.96 | 3.00 | 14,050 | 31.9% |
| 5,000 | 7.78 | 7.09 | 12,942 | 33.8% |
| 10,000 | 12.06 | 8.86 | 11,993 | 22.8% |
| 20,000 | 20.84 | 9.34 | 9,699 | 11.2% |
| 25,000 | 25.34 | 9.47 | 6,022 | 6.0% |
| 30,000 | 30.48 | 9.90 | 1,484 | 1.4% |
| 40,000 | 40.43 | 10.00 | 8 | 0.0% |

## Reproducing the results

With Docker Desktop running, execute the commands sequentially from the project root. Each run writes to a separate directory. Local type checking requires the dependencies pinned in the lockfile.

```sh
npm ci
npm run check
for target in postgres redis r1 r3; do
  npm run "bench:$target" -- --smoke || exit 1
done
npm run bench:postgres
npm run bench:redis
npm run bench:r1
npm run bench:r3
npm run bench:postgres -- --rates 10000,20000,15000
```

The following command regenerates the main comparison tables from the saved data. For a new series, replace the paths with the directories printed by the corresponding benchmark commands.

```sh
node compare.mjs results/2026-12-25T11-26-11.082Z-bench-redis \
  results/2026-12-25T11-33-43.969Z-bench-r1 \
  results/2026-12-25T11-40-21.713Z-bench-r3 \
  results/2026-12-25T11-18-32.450Z-bench-postgres
```
