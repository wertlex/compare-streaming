# Repeating the Redis Streams and NATS JetStream comparison

**Redis and JetStream R1 reproduced their first-series throughput within 0.1%.** Redis confirmed about 49,700 messages/s in both series and JetStream R1 about 25,000. For JetStream R3, the highest rate that passed all three windows fell from 15,000 to 12,500 messages/s. At the same offered rate of 15,000 messages/s, average confirmed throughput changed by just 0.27%. Delivery p99 rose from 34.6 to 92.2 ms, and the backlog exceeded the stability limits in two windows.

At **10,000 messages/s**, delivery p99 rose for all three configurations in the second series. It increased by 0.61 ms for Redis, 0.15 ms for R1, and 0.74 ms for R3. The median stayed below one millisecond in all six measurements.

**A Redis spike at 5,000 messages/s showed how a single window can affect the search.** In the second repeat, delivery p99 reached 249.6 ms. The backlog rose to 947 messages at the 11-second mark and fell to nine by the end of the 12th second. Confirmed throughput averaged 4,999 messages/s, but the backlog slope across 12 samples reached 29.4 messages/s against a limit of 10. As a result, the search reported 4,375 messages/s as the highest passing rate. Later in the same series, Redis passed all three windows at 50,000 messages/s. The tables below include the spike.

## Method

Both series ran on December 15, 2026, on the same Apple M2 Max Mac. Their start times were two hours and 25 minutes apart. Both tested Redis, R1, and R3 sequentially in that order. Broker image IDs, Node.js 24.24.0, Docker Engine 29.10.1, Compose 5.8.1, and VM resources of 12 CPUs and 7.75 GiB were identical. A background scheduler was also running in Docker before the second series. One snapshot showed it using 0.15% CPU and 219 MiB of memory. These observations do not establish the cause of the spikes.

We first repeated the entire original adaptive load search. Each rate had three 12-second windows, each preceded by a two-second warm-up. In the original search, a single failed repeat triggers a shift to lower rates.

We then tested every rate from the first series that the second search skipped. There were six such rates for Redis and one for R3. The new `--rates` option lets you reproduce those measurements. It changes only the load schedule. The measurement code, warm-up, and pass criteria stay the same. Each additional run started with fresh volumes. The tables include three windows per tested rate in each series.

```sh
npm run bench:redis -- --rates 10000,20000,40000,80000,60000,50000
npm run bench:r3 -- --rates 17500
```

Percentages below show changes relative to the first series. The two series illustrate the variation observed on this machine. More independent series would be needed to estimate the likelihood of such spikes or calculate a confidence interval.

## Throughput

The three load columns show offered rates in messages/s. Confirmed throughput comes from the highest passing rate in each series.

| Configuration | Search 1 | Search 2 | Best in series 2¹ | Confirmed (msg/s), 1 → 2 | Change |
| --- | --- | --- | --- | --- | --- |
| Redis | 50,000 | 4,375 | 50,000 | 49,740.9 → 49,691.3 | −0.1% |
| JetStream R1 | 25,000 | 25,000 | 25,000 | 24,996.6 → 24,995.9 | <0.05% in absolute terms |
| JetStream R3 | 15,000 | 12,500 | 12,500 | 14,990.6 → 12,483.6 | −16.7% |

¹ Includes separate tests of rates that the adaptive search skipped. A rate passes when all three windows pass.

The following table compares both series at the highest rate each configuration passed in the first series.

| Configuration | Offered (msg/s) | Windows passed out of 3, 1 → 2 | Confirmed (msg/s), 1 → 2 | Delivery p99 (ms), 1 → 2 |
| --- | --- | --- | --- | --- |
| Redis | 50,000 | 3 → 3 | 49,740.9 → 49,691.3 | 6.503 → 5.911 |
| JetStream R1 | 25,000 | 3 → 3 | 24,996.6 → 24,995.9 | 8.127 → 8.131 |
| JetStream R3 | 15,000 | 3 → 1 | 14,990.6 → 14,949.8 | 34.559 → 92.223 |

## Latency at 10,000 messages/s

Percentiles use pooled histograms from the three windows in each series.

| Delivery to handler | Series 1, p50 / p95 / p99 (ms) | Series 2, p50 / p95 / p99 (ms) | Change in p99 |
| --- | --- | --- | --- |
| Redis | 0.447 / 1.417 / 2.501 | 0.537 / 1.177 / 3.109 | +24.3% |
| JetStream R1 | 0.576 / 1.125 / 3.671 | 0.515 / 1.042 / 3.817 | +4.0% |
| JetStream R3 | 0.743 / 1.919 / 4.731 | 0.818 / 2.367 / 5.475 | +15.7% |

| Publish acknowledgment | Series 1, p50 / p95 / p99 (ms) | Series 2, p50 / p95 / p99 (ms) | Change in p99 |
| --- | --- | --- | --- |
| Redis | 0.253 / 0.855 / 1.535 | 0.313 / 0.562 / 1.743 | +13.6% |
| JetStream R1 | 0.359 / 0.616 / 1.793 | 0.355 / 0.614 / 2.055 | +14.6% |
| JetStream R3 | 0.487 / 0.790 / 2.553 | 0.526 / 0.804 / 2.631 | +3.1% |

| Configuration | Delivery p99 range across three windows, series 1 (ms) | Series 2 (ms) |
| --- | --- | --- |
| Redis | 2.441–2.545 | 2.759–3.627 |
| JetStream R1 | 2.961–4.203 | 3.447–4.017 |
| JetStream R3 | 3.837–5.111 | 4.895–7.063 |

## Comparison at each shared rate

Arrows show the change from the first series to the second. Under overload, delivery latency includes time spent waiting in the backlog.

### Redis

| Offered (msg/s) | Windows passed out of 3 | Delivery p99 (ms) | Change | Publish ack p99 (ms) |
| --- | --- | --- | --- | --- |
| 50 | 3 → 3 | 2.001 → 2.607 | +30.3% | 2.427 → 3.257 |
| 1,000 | 3 → 3 | 1.262 → 3.411 | +170.3% | 1.040 → 2.817 |
| 2,500 | 3 → 3 | 2.107 → 3.283 | +55.8% | 1.552 → 2.541 |
| 5,000 | 3 → 2 | 2.305 → 126.207 | +5,375.4% | 1.422 → 3.385 |
| 10,000 | 3 → 3 | 2.501 → 3.109 | +24.3% | 1.535 → 1.743 |
| 20,000 | 3 → 3 | 4.155 → 4.603 | +10.8% | 2.193 → 2.359 |
| 40,000 | 3 → 3 | 5.667 → 8.519 | +50.3% | 2.877 → 2.681 |
| 50,000 | 3 → 3 | 6.503 → 5.911 | −9.1% | 2.801 → 2.393 |
| 60,000 | 0 → 0 | 931.839 → 1,010.687 | +8.5% | 2.865 → 2.595 |
| 80,000 | 0 → 0 | 5,373.951 → 5,423.103 | +0.9% | 3.229 → 3.003 |

### JetStream R1

| Offered (msg/s) | Windows passed out of 3 | Delivery p99 (ms) | Change | Publish ack p99 (ms) |
| --- | --- | --- | --- | --- |
| 50 | 3 → 3 | 3.225 → 5.227 | +62.1% | 3.019 → 4.275 |
| 1,000 | 3 → 3 | 4.111 → 1.897 | −53.9% | 2.277 → 1.676 |
| 2,500 | 3 → 3 | 2.281 → 2.127 | −6.8% | 2.011 → 1.984 |
| 5,000 | 3 → 3 | 2.581 → 2.733 | +5.9% | 2.203 → 2.321 |
| 10,000 | 3 → 3 | 3.671 → 3.817 | +4.0% | 1.793 → 2.055 |
| 20,000 | 3 → 3 | 6.423 → 6.827 | +6.3% | 2.529 → 2.631 |
| 25,000 | 3 → 3 | 8.127 → 8.131 | <0.05% in absolute terms | 2.809 → 2.765 |
| 30,000 | 0 → 1 | 355.583 → 193.151 | −45.7% | 3.191 → 3.075 |
| 40,000 | 0 → 0 | 4,845.567 → 4,882.431 | +0.8% | 3.887 → 3.829 |

### JetStream R3

| Offered (msg/s) | Windows passed out of 3 | Delivery p99 (ms) | Change | Publish ack p99 (ms) |
| --- | --- | --- | --- | --- |
| 50 | 3 → 3 | 6.103 → 6.535 | +7.1% | 5.175 → 5.947 |
| 1,000 | 3 → 3 | 1.194 → 1.020 | −14.6% | 0.736 → 0.556 |
| 2,500 | 3 → 3 | 1.721 → 1.648 | −4.2% | 0.930 → 0.910 |
| 5,000 | 3 → 3 | 2.535 → 2.639 | +4.1% | 1.648 → 1.558 |
| 10,000 | 3 → 3 | 4.731 → 5.475 | +15.7% | 2.553 → 2.631 |
| 15,000 | 3 → 1 | 34.559 → 92.223 | +166.9% | 3.457 → 3.943 |
| 17,500 | 0 → 0 | 2,058.239 → 1,576.959 | −23.4% | 3.721 → 3.621 |
| 20,000 | 0 → 0 | 3,670.015 → 3,665.919 | −0.1% | 3.583 → 3.769 |

## Raw data

The second series included 90 windows counting the additional tests. The client sent and confirmed 17,700,152 unique messages with no redeliveries.

| Configuration | First series | Repeat search | Additional measurements |
| --- | --- | --- | --- |
| Redis | [Series 1](results/2026-12-15T13-21-00.171Z-bench-redis/result.json) | [Series 2](results/2026-12-15T15-45-51.448Z-bench-redis/result.json) | [Follow-up](results/2026-12-15T16-02-50.584Z-fixed-redis/result.json) |
| JetStream R1 | [Series 1](results/2026-12-15T13-28-29.852Z-bench-r1/result.json) | [Series 2](results/2026-12-15T15-50-09.017Z-bench-r1/result.json) | — |
| JetStream R3 | [Series 1](results/2026-12-15T13-35-07.630Z-bench-r3/result.json) | [Series 2](results/2026-12-15T15-56-47.042Z-bench-r3/result.json) | [Follow-up](results/2026-12-15T16-07-31.103Z-fixed-r3/result.json) |
