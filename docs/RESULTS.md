# Results

All numbers come from the files in [results/raw](../results/raw), measured on 2026-12-31 (UTC).

## Setup

- One machine with a 12th Gen Intel Core i7-12700H (20 threads) and 61 GB of memory. It also runs unrelated services, so other work competes for its CPU.
- MySQL, Kafka, two engines, three workers and the load generator all share that machine, in Docker.
- MySQL flushes both logs on every commit (`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`).
- Kafka runs with one broker, except in the Kubernetes test, which has three.
- The broker session timeout is 1 s. Kafka's default is 45 s.

## Concurrency and throughput

Each workflow has five tasks with a 25-second durable timer between them. Workers do no work in these tasks, so this measures the engine. New workflows start at 1,300 per second for three minutes.

| Measure | Result |
|---|---|
| Workflows completed | 234,000 of 234,000 |
| Tasks completed | 1,170,000 of 1,170,000, no attempt repeated |
| Most workflows open at once | 130,996 |
| Time above 100,000 open | 127 s |
| Tasks per second, best full minute | 6,501 |
| Slowest second in that minute | 5,602 |
| Time from task ready to worker start | p50 51 ms, p99 121 ms |
| Time from task finished to stored in MySQL | p50 40 ms, p99 99 ms |
| Start request | p50 26 ms, p99 54 ms |

Tasks per second here is the rate offered by the generator, not a measured maximum. Averaged over the whole run, including the ramp up and down, it is 4,163.

```bash
RUN=my-run RATE=1300 COUNT=234000 WAIT_MS=25000 scripts/bench-throughput.sh
```

## Recovery

One worker or one engine gets `SIGKILL` under 300 workflow starts (1,500 tasks) per second. The tables show the longest wait of any single task after the kill: until a worker started it, and until its result was in MySQL.

Runs with CPU to spare:

| Run | Killed | Longest wait to start | Longest wait to store |
|---|---|---|---|
| kill-worker-3 | worker | 908 ms | 50 ms |
| kill-worker-4 | worker | 1,214 ms | 79 ms |
| kill-worker-5 | worker | 1,237 ms | 74 ms |
| fresh-worker-1 | worker | 1,210 ms | 532 ms |
| fresh-worker-2 | worker | 997 ms | 80 ms |
| fresh-worker-3 | worker | 1,152 ms | 84 ms |
| kill-engine-3 | engine | 201 ms | 310 ms |
| kill-engine-4 | engine | 1,027 ms | 1,028 ms |
| kill-engine-5 | engine | 599 ms | 776 ms |
| fresh-engine-1 | engine | 1,037 ms | 1,273 ms |
| fresh-engine-2 | engine | 1,074 ms | 989 ms |
| fresh-engine-3 | engine | 1,080 ms | 1,163 ms |

Most of this is the 1 s Kafka needs to notice the dead process.

Runs on a saturated machine:

| Run | Killed | Longest wait to start | Longest wait to store |
|---|---|---|---|
| kill-worker-1 | worker | 18,727 ms | 11,664 ms |
| kill-engine-1 | engine | 8,284 ms | 7,257 ms |
| kill-worker-2 | worker | 3,648 ms | 8,768 ms |
| kill-engine-2 | engine | 2,820 ms | 1,982 ms |

These four came first in their series and missed the 2 s target. The machine was 95% busy at the time, with a 5-minute load average of 82 on 20 threads. The load came from an unrelated batch job on the same machine. It ran from 01:20:32 to 01:29:43 UTC, all four kills fall inside that time, and the next kill, two seconds after it ended, recovered in 908 ms. The three `fresh` pairs repeat the same start from empty databases with CPU to spare, and all of them recovered in time.

The lesson holds in production too: recovery under 2 s needs free CPU. Nothing was lost in any of the 16 runs, and every workflow finished.

```bash
TARGET=engine scripts/bench-recovery.sh
```

## Faults

These tests use the order saga. Every handler fails 10% of the time, half of those after its change was already made. Some orders are always refused by the last step. Afterwards every order is compared with the stock, account and operation tables.

| Test | Faults | Orders | Completed | Undone | Wrong |
|---|---|---|---|---|---|
| chaos-services | `SIGKILL` of payment, engine, inventory, MySQL, Kafka and shipping within 45 s | 9,000 | 8,160 | 840 | 0 |
| chaos-kafka-loss | Kafka loses every message, topic and consumer group; nothing else is restarted | 4,000 | 3,675 | 325 | 0 |
| k8s-chaos | Payment, engine, Kafka, MySQL and inventory pods force-deleted, and the engine rolled | 6,000 | 5,480 | 520 | 0 |

"Wrong" counts completed orders with a missing effect, undone orders with a leftover effect, and items or customers whose totals do not add up. No order stayed open or ended as `FAILED`.

The Kafka loss test takes about two minutes, because a lost task is resent only when its attempt ends, 30 s in this workflow.

## What was not measured

- Several machines, a replicated MySQL or a managed cloud database
- The highest possible throughput
- Workers that do heavy work
- Runs longer than a few minutes
