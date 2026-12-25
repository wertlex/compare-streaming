# Redis Streams and NATS JetStream for chat delivery

[Repeat experiment and variation between the two series](REPEAT.md)

On December 15, 2026, an Apple M2 Max Mac sustained **49,700 confirmed messages/s with Redis**, **25,000 with JetStream R1**, and **15,000 with JetStream R3**. At the highest passing rates, Redis processed about twice as many messages per second as R1 and 3.3 times as many as R3. Moving from one to three replicas of both the stream and the consumer reduced measured JetStream throughput by about 40%.

At **10,000 messages/s**, median delivery latency stayed below one millisecond across all configurations. The difference was more pronounced at p99, with **2.50 ms for Redis, 3.67 ms for R1, and 4.73 ms for R3**. At 5,000 messages/s, p99 values were closer, ranging from 2.31 to 2.58 ms. Variation across repeats also matters. At 1,000 messages/s, for example, the three R1 delivery p99 values were 1.55, 8.03, and 1.60 ms.

Publish acknowledgment and delivery latency diverged near saturation. R3 still kept up at 15,000 messages/s, but delivery p99 had already reached 34.6 ms. At 17,500 messages/s, publish acknowledgment p99 was 3.72 ms while delivery p99 exceeded two seconds as messages queued up before reaching the handler.

## Experimental setup

- Docker Desktop on macOS 26.7.3, arm64, Docker Engine 29.10.1, and Compose 5.8.1. The VM had 12 CPUs and 7.75 GiB of memory. The macOS volume had about 209 GiB free before testing. Resources were sufficient for all runs.
- Redis 8.12.1 used AOF with `appendfsync everysec`. NATS 2.14.7 used file storage with an explicit one-second sync interval. Each R3 node had its own volume on the same Mac. The results include local replication and acknowledgments by the replicated consumer.
- The shared client used Node.js 24.24.0, ioredis 6.2.0, and version 3.5.0 of the JetStream and NATS transport libraries. One publisher and one handler exchanged JSON messages of exactly 1,024 bytes. The handler read up to ten messages at a time and waited for server confirmation after processing.
- Configurations ran sequentially. Each rate had three 12-second measurement windows, each preceded by a two-second warm-up. Across 81 windows, the client sent and confirmed 16,959,971 unique messages with no recorded redeliveries. This includes messages sent during overload that the handler confirmed after the window closed.
- The measured limit applies to the complete path with this Node.js client, acknowledgment strategy, and short measurement windows. The rates between the highest passing and lowest failing levels remain untested. [Methodology and commands](README.md)

## Sustained throughput

| Configuration | Highest passing rate (msg/s) | Confirmed at that rate (msg/s) | Lowest failing rate (msg/s) |
| --- | --- | --- | --- |
| Redis | 50,000 | 49,740.9 | 60,000 |
| JetStream R1 | 25,000 | 24,996.6 | 30,000 |
| JetStream R3 | 15,000 | 14,990.6 | 17,500 |

## Delivery latency at shared rates

Each cell shows p50 / p95 / p99 in milliseconds. Only rates that all configurations sustained are shown.

| Offered (msg/s) | Redis | JetStream R1 | JetStream R3 |
| --- | --- | --- | --- |
| 50 | 0.980 / 1.521 / 2.001 | 1.232 / 2.151 / 3.225 | 2.587 / 4.599 / 6.103 |
| 1,000 | 0.308 / 0.760 / 1.262 | 0.407 / 1.061 / 4.111 | 0.517 / 0.684 / 1.194 |
| 2,500 | 0.534 / 1.023 / 2.107 | 0.382 / 1.213 / 2.281 | 0.585 / 0.744 / 1.721 |
| 5,000 | 0.566 / 1.074 / 2.305 | 0.402 / 1.277 / 2.581 | 0.620 / 1.105 / 2.535 |
| 10,000 | 0.447 / 1.417 / 2.501 | 0.576 / 1.125 / 3.671 | 0.743 / 1.919 / 4.731 |

## All tested rates

Rates are averages across repeats. Percentiles use pooled histograms for all messages sent at each rate.

### Redis

[Per-repeat measurements](results/2026-12-15T13-21-00.171Z-bench-redis/result.json) · [Environment](results/2026-12-15T13-21-00.171Z-bench-redis/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 0.980 / 1.521 / 2.001 | 1.171 / 1.793 / 2.427 | 3/3 |
| 1,000 | 1,000.0 | 999.9 | 35,999 | 0.308 / 0.760 / 1.262 | 0.302 / 0.606 / 1.040 | 3/3 |
| 2,500 | 2,499.9 | 2,499.8 | 89,996 | 0.534 / 1.023 / 2.107 | 0.348 / 0.731 / 1.552 | 3/3 |
| 5,000 | 4,999.7 | 4,999.2 | 179,989 | 0.566 / 1.074 / 2.305 | 0.369 / 0.734 / 1.422 | 3/3 |
| 10,000 | 9,999.5 | 9,998.7 | 359,983 | 0.447 / 1.417 / 2.501 | 0.253 / 0.855 / 1.535 | 3/3 |
| 20,000 | 19,999.2 | 19,994.6 | 719,971 | 0.668 / 1.359 / 4.155 | 0.336 / 0.529 / 2.193 | 3/3 |
| 40,000 | 39,890.3 | 39,884.8 | 1,436,049 | 0.881 / 3.197 / 5.667 | 0.391 / 0.714 / 2.877 | 3/3 |
| 50,000 | 49,743.6 | 49,740.9 | 1,790,771 | 1.137 / 4.531 / 6.503 | 0.315 / 0.775 / 2.801 | 3/3 |
| 60,000 | 59,549.8 | 55,045.5 | 2,143,791 | 508.159 / 900.095 / 931.839 | 0.380 / 0.658 / 2.865 | 0/3 |
| 80,000 | 78,855.3 | 48,482.0 | 2,838,790 | 3,715.071 / 5,300.223 / 5,373.951 | 0.465 / 1.122 / 3.229 | 0/3 |

### JetStream R1

[Per-repeat measurements](results/2026-12-15T13-28-29.852Z-bench-r1/result.json) · [Environment](results/2026-12-15T13-28-29.852Z-bench-r1/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 1.232 / 2.151 / 3.225 | 1.122 / 2.002 / 3.019 | 3/3 |
| 1,000 | 999.9 | 999.9 | 35,998 | 0.407 / 1.061 / 4.111 | 0.341 / 0.860 / 2.277 | 3/3 |
| 2,500 | 2,495.8 | 2,495.8 | 89,847 | 0.382 / 1.213 / 2.281 | 0.329 / 1.142 / 2.011 | 3/3 |
| 5,000 | 4,999.6 | 4,999.3 | 179,987 | 0.402 / 1.277 / 2.581 | 0.329 / 1.004 / 2.203 | 3/3 |
| 10,000 | 9,998.5 | 9,998.5 | 359,947 | 0.576 / 1.125 / 3.671 | 0.359 / 0.616 / 1.793 | 3/3 |
| 20,000 | 19,998.1 | 19,997.1 | 719,932 | 0.768 / 3.093 / 6.423 | 0.320 / 0.650 / 2.529 | 3/3 |
| 25,000 | 24,999.1 | 24,996.6 | 899,968 | 0.691 / 6.179 / 8.127 | 0.349 / 0.820 / 2.809 | 3/3 |
| 30,000 | 29,978.4 | 29,244.7 | 1,079,221 | 134.655 / 306.175 / 355.583 | 0.382 / 1.081 / 3.191 | 0/3 |
| 40,000 | 39,971.3 | 25,356.7 | 1,438,965 | 3,430.399 / 4,739.071 / 4,845.567 | 0.431 / 1.963 / 3.887 | 0/3 |

### JetStream R3

[Per-repeat measurements](results/2026-12-15T13-35-07.630Z-bench-r3/result.json) · [Environment](results/2026-12-15T13-35-07.630Z-bench-r3/environment.json)

| Offered (msg/s) | Sent (msg/s) | Confirmed in window (msg/s) | Samples | Delivery p50/p95/p99 (ms) | Publish ack p50/p95/p99 (ms) | Repeats passed |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 50.0 | 50.0 | 1,800 | 2.587 / 4.599 / 6.103 | 1.967 / 3.601 / 5.175 | 3/3 |
| 1,000 | 1,000.0 | 999.9 | 36,000 | 0.517 / 0.684 / 1.194 | 0.346 / 0.460 / 0.736 | 3/3 |
| 2,500 | 2,499.8 | 2,499.7 | 89,991 | 0.585 / 0.744 / 1.721 | 0.332 / 0.507 / 0.930 | 3/3 |
| 5,000 | 4,999.6 | 4,999.4 | 179,984 | 0.620 / 1.105 / 2.535 | 0.425 / 0.608 / 1.648 | 3/3 |
| 10,000 | 9,999.6 | 9,999.0 | 359,987 | 0.743 / 1.919 / 4.731 | 0.487 / 0.790 / 2.553 | 3/3 |
| 15,000 | 14,998.4 | 14,990.6 | 539,942 | 2.855 / 19.903 / 34.559 | 0.615 / 1.166 / 3.457 | 3/3 |
| 17,500 | 17,493.3 | 14,965.6 | 629,757 | 964.607 / 1,961.983 / 2,058.239 | 0.702 / 1.449 / 3.721 | 0/3 |
| 20,000 | 19,991.8 | 15,205.3 | 719,706 | 1,849.343 / 3,465.215 / 3,670.015 | 0.681 / 1.432 / 3.583 | 0/3 |
