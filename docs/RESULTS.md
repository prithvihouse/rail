# Results

Only real, recorded output goes here. Every section names the environment
and settings it was measured with.

## Environment

| | |
|---|---|
| OS | macOS 27.2.1 (Darwin 27.2.0), arm64 |
| CPU | Apple M2, 8 cores |
| RAM | 8 GiB |
| Filesystem | APFS |
| Disk | internal Apple SSD (Apple Fabric) |
| Go | go1.27.4 darwin/arm64 |
| fsync on macOS | Go's `File.Sync` calls `fcntl(F_FULLFSYNC)`, which also flushes the drive's write cache. It is much slower than `fsync(2)` on Linux; numbers here are not comparable with Linux numbers. |

## Broker crash tests (Phase 4)

**These are process-crash trials** (SIGKILL, or a failpoint calling
`os.Exit(137)`). A killed process leaves the OS page cache intact, so these
results do **not** show durability across power loss or an OS crash.

Command: `make crashtest ITER=1000 SEED=20261202 FSYNC=always,batch`
(raild built with `-tags failpoints`, `-checkpoint-interval 10ms`,
`-max-attempts 2`, `-batch-interval 2ms`). Scenarios per trial:

- **publish+SIGKILL**: 8 publishers, SIGKILL after 10–260 ms.
- **publish+after_append_before_sync / after_sync_before_response**: 8
  publishers, crash on the Nth hit of the failpoint.
- **consume+before_checkpoint_rename**: 480 messages, consumers ack (skipping
  some first attempts), crash just before a checkpoint rename; verify the
  group resumes exactly at the checkpoint on disk.
- **dlq+after_dlq_before_done**: 40 messages, all nacked until dead-lettered,
  crash after a DLQ record is durable but before the source is marked done;
  verify no message is lost from both places and every message ends in the DLQ.

"acked publishes" = successful Publish responses received before the crash
(checked byte-for-byte after restart in the publish scenarios). "unacked
records that survived" = records present after restart whose Publish never
got a response (allowed). "duplicate DLQ records" = same stable ID twice
(allowed: DLQ delivery is at-least-once).

### fsync=always — 1000 process-crash trials, 8m14s

| scenario | trials | crashed by failpoint | acked publishes | unacked records that survived | duplicate DLQ records | trials with violations |
|---|---|---|---|---|---|---|
| consume+before_checkpoint_rename | 153 | 150 | 73440 | 0 | 0 | 0 |
| dlq+after_dlq_before_done | 150 | 150 | 6000 | 0 | 435 | 0 |
| publish+SIGKILL | 381 | 0 | 18775 | 2926 | 0 | 0 |
| publish+after_append_before_sync | 163 | 163 | 23078 | 1223 | 0 | 0 |
| publish+after_sync_before_response | 153 | 153 | 8168 | 1221 | 0 | 0 |
| **total** | 1000 | 616 | 129461 | 5370 | 435 | 0 |

### fsync=batch — 1000 process-crash trials, 6m5s

| scenario | trials | crashed by failpoint | acked publishes | unacked records that survived | duplicate DLQ records | trials with violations |
|---|---|---|---|---|---|---|
| consume+before_checkpoint_rename | 153 | 141 | 73440 | 0 | 0 | 0 |
| dlq+after_dlq_before_done | 150 | 150 | 6000 | 0 | 312 | 0 |
| publish+SIGKILL | 381 | 0 | 70596 | 2353 | 0 | 0 |
| publish+after_append_before_sync | 163 | 163 | 23560 | 998 | 0 | 0 |
| publish+after_sync_before_response | 153 | 153 | 58679 | 1224 | 0 | 0 |
| **total** | 1000 | 607 | 232275 | 4575 | 312 | 0 |

**Result (always + batch): 2000 process-crash trials, 0 violations.**

### fsync=never — 1000 process-crash trials, 15m20s

Command: `make crashtest ITER=1000 SEED=20261202 FSYNC=never`. `never` makes
no durability promise, so data loss here would be permitted and would not be a
correctness regression. Observed:

| scenario | trials | crashed by failpoint | acked publishes | unacked records that survived | duplicate DLQ records | trials with violations |
|---|---|---|---|---|---|---|
| consume+before_checkpoint_rename | 153 | 126 | 73440 | 0 | 0 | 0 |
| dlq+after_dlq_before_done | 150 | 150 | 6000 | 0 | 1100 | 0 |
| publish+SIGKILL | 381 | 0 | 1668780 | 265 | 0 | 0 |
| publish+after_append_before_sync | 163 | 163 | 24104 | 411 | 0 | 0 |
| publish+after_sync_before_response | 153 | 0 | 18508998 | 156 | 0 | 0 |
| **total** | 1000 | 439 | 20281322 | 832 | 1100 | 0 |

What this shows and doesn't:

- **0 acknowledged records were lost in 1000 process-crash trials.** That is
  expected and is *not* evidence that `never` is durable: a killed process
  leaves its writes in the OS page cache, which the kernel still writes to
  disk. A power loss or OS crash would lose whatever was not yet written back.
- `after_sync_before_response` **never fired** under `never` (0 of 153):
  there is no fsync, so the failpoint is never reached. Those trials published
  until the harness's failpoint timeout and were then SIGKILLed, which is why
  they acknowledged far more publishes. Treat them as long SIGKILL trials.
- The checkpoint failpoint fired in 126 of 153 trials (the rest were
  SIGKILLed after the timeout); checkpoint files are still written with
  fsync + rename regardless of the log's policy.
- Duplicate DLQ records are more common (1100) because nacks and DLQ appends
  are much faster without fsync, so more messages reach the DLQ before the
  crash.

## Ledger crash test (Phase 5)

**Process-crash trials** of the ledger *consumer* (`raild` and PostgreSQL
keep running). Not evidence about power loss.

Environment: as above; PostgreSQL 18.1 (`postgres:18.1-alpine`) in Docker
Desktop 28.5.1; `raild -fsync always` (native).

Command: `make ledger-crashtest ITER=200 SEED=20261202`

```
events: 591 generated, 619 published (28 duplicate publishes), consumer kills: 200 (96 by failpoint after_commit_before_ack, 104 by SIGKILL)
verified: 591 events processed, 291 journal entries, 8 accounts, trial balance debits=20968610 credits=20968610
RESULT: PASS (no violations)
```

The consumer was killed 200 times (96 times right after a commit and before
its ack, 104 times by SIGKILL at a random moment) while 619 messages flowed,
28 of them duplicate publishes. Afterwards every one of the 591 valid events
was processed exactly once, the 291 journal entries matched an independent
recomputation from the generated events, and debits equalled credits.

## Reconciliation demo (Phase 5)

Command: `make reconcile SEED=42` (generator defaults: 5 merchants, 3 days,
100 payments/day, one missing bank line, one duplicated bank line, one wrong
amount injected).

```
wrote 604 events and 29 bank lines (injected: missing=[evt_1705a9b73b865ee5] duplicated=[po_m_004_20260106] wrong_amount=[evt_0525ffffa60b7f51])
matched:            27
missing in ledger:  0
missing in bank:    1
  - evt_1705a9b73b865ee5 $383.56 debit (event evt_1705a9b73b865ee5)
amount mismatch:    1
  - evt_0525ffffa60b7f51 ledger $327.58 debit, bank $335.03 debit
duplicates in bank: 1
  - 2026-01-06 po_m_004_20260106 $8907.23 debit
TOTAL debits $209010.73 credits $209010.73  balanced=true
negative merchant balances: 0
```

The report found exactly the three injected problems and nothing else.

## Benchmarks (Phase 6)

All numbers come from `make bench` (raw per-run results were written to
`bench-out/raw.jsonl`, which is not committed). Environment as at the top of
this file: **macOS 27.2.1, Apple M2 (8 cores), 8 GiB RAM, APFS, internal
SSD, Go 1.27.4**. Rail ran natively; `fsync` on macOS is `F_FULLFSYNC`.

Method (see DECISIONS D28): closed-loop producers (each waits for its
publish before sending the next), 4 consumer goroutines consuming up to 100
messages per call and acking each batch, a fresh broker (empty data dir) per
run, 5 s warm-up, 30 s measured window, 5 repetitions, **median** of each
metric. Payloads are fixture payment-event JSON padded or cut to 128 B or
1 KiB. "e2e p99" is publish start → consumer receives the message. Defaults:
`-batch-interval 5ms`, `-batch-size 256`.

### Rail (native)

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| rail | always | 1 | 128 B | 339 | 339 | 2.99ms | 5.26ms | 6.96ms | 7.91ms | 0 |
| rail | always | 1 | 1024 B | 312 | 312 | 3.02ms | 5.45ms | 8.02ms | 9.40ms | 0 |
| rail | always | 16 | 128 B | 2436 | 2436 | 6.06ms | 11.10ms | 17.74ms | 20.15ms | 0 |
| rail | always | 16 | 1024 B | 2447 | 2447 | 6.08ms | 10.74ms | 14.74ms | 16.59ms | 0 |
| rail | always | 64 | 128 B | 8747 | 8749 | 6.79ms | 12.52ms | 16.72ms | 18.24ms | 0 |
| rail | always | 64 | 1024 B | 9426 | 9428 | 6.63ms | 10.98ms | 13.91ms | 16.55ms | 0 |
| rail | batch | 1 | 128 B | 123 | 123 | 8.01ms | 9.65ms | 12.11ms | 12.91ms | 0 |
| rail | batch | 1 | 1024 B | 122 | 122 | 8.03ms | 9.82ms | 12.10ms | 13.18ms | 0 |
| rail | batch | 16 | 128 B | 1992 | 1993 | 7.97ms | 10.02ms | 13.82ms | 15.79ms | 0 |
| rail | batch | 16 | 1024 B | 1946 | 1946 | 8.04ms | 10.08ms | 13.97ms | 15.96ms | 0 |
| rail | batch | 64 | 128 B | 7915 | 7915 | 7.97ms | 10.38ms | 14.67ms | 16.16ms | 0 |
| rail | batch | 64 | 1024 B | 6781 | 6781 | 8.20ms | 14.04ms | 27.57ms | 30.58ms | 0 |
| rail | never | 1 | 128 B | 14320 | 14320 | 0.06ms | 0.10ms | 0.18ms | 0.34ms | 0 |
| rail | never | 1 | 1024 B | 13782 | 13782 | 0.06ms | 0.11ms | 0.19ms | 0.35ms | 0 |
| rail | never | 16 | 128 B | 71225 | 71226 | 0.20ms | 0.37ms | 0.56ms | 0.89ms | 0 |
| rail | never | 16 | 1024 B | 55811 | 55811 | 0.24ms | 0.48ms | 1.12ms | 2.35ms | 0 |
| rail | never | 64 | 128 B | 82173 | 82174 | 0.83ms | 1.50ms | 3.05ms | 4.09ms | 0 |
| rail | never | 64 | 1024 B | 65687 | 65691 | 1.02ms | 1.97ms | 3.99ms | 5.92ms | 0 |

What the numbers say:

- **One fsync costs about 3 ms here.** With 1 producer, `always` does one
  fsync per publish: ~340 msgs/s, p50 3 ms. That is the price of
  `F_FULLFSYNC` on this SSD (it flushes the drive's cache, which Linux
  `fsync` on many setups does not), so expect very different numbers on
  Linux.
- **Group commit is what makes durability affordable.** With 64 producers,
  `always` reaches ~9k msgs/s at about the same p50 (6.6–6.8 ms) — 26–30× the
  single-producer throughput — because concurrent publishers share
  each fsync (after the B7 fix below).
- **`batch` (5 ms) is slower than `always` on this machine** for closed-loop
  load: one fsync per cycle, and a cycle is the 5 ms timer *plus* the fsync
  (~3.4 ms), so p50 is pinned near 8 ms and 1 producer gets ~120 msgs/s. The
  timer only pays off when an fsync is cheap compared to the interval, or
  when there are many more concurrent writers than one fsync's worth.
  Under `always`, the waiting publishers themselves form the batch.
- **`never` is 7–42× faster** than `always` and has no durability
  guarantee. Its ceiling (~70–80k msgs/s at 128 B) is the per-record
  `write(2)` syscall made under the log mutex plus one gRPC round trip per
  publish (see the profiling section).
- **1 KiB vs 128 B** barely matters under `always`/`batch` (fsync dominates)
  and costs 4% (1 producer) to 22% (16 producers) under `never` (more bytes copied through gRPC and
  `write`).
- **Consumers kept up in every cell**: consume msgs/s ≈ publish msgs/s, and
  end-to-end p99 is only a few ms above publish p99.
- **0 errors** in every run.

### Redis Streams comparison

Redis 8.4.0 (`redis:8.4.0-alpine`) in Docker Desktop 28.5.1 (a Linux VM:
kernel 6.10.14-linuxkit, 8 vCPUs, 3.8 GiB), base config `deploy/redis.conf`
(`appendonly no`, `save ""`), switched per run with `CONFIG SET`:

| mode | settings |
|---|---|
| aof-always | `appendonly yes`, `appendfsync always`, `save ""` |
| aof-everysec | `appendonly yes`, `appendfsync everysec`, `save ""` |
| off | `appendonly no`, `save ""` |

Commands: `XADD` (publish), `XREADGROUP ... COUNT 100 BLOCK 100` (consume),
`XACK` per batch. Client: go-redis v9.24.1, pool size 256. Same load shape,
durations and repetitions as Rail. Matched durability: Rail
`always`/`batch` ↔ Redis `aof-always`; Rail `never` ↔ Redis `off`;
`aof-everysec` is reported separately (it can lose about a second of
acknowledged writes).

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| redis | aof-always | 1 | 128 B | 960 | 960 | 0.74ms | 2.71ms | 4.68ms | 4.70ms | 0 |
| redis | aof-always | 1 | 1024 B | 865 | 865 | 0.84ms | 3.05ms | 5.71ms | 5.73ms | 0 |
| redis | aof-always | 16 | 128 B | 8124 | 8125 | 1.41ms | 4.33ms | 8.30ms | 11.96ms | 0 |
| redis | aof-always | 16 | 1024 B | 6361 | 6361 | 1.87ms | 6.24ms | 10.28ms | 14.97ms | 0 |
| redis | aof-always | 64 | 128 B | 17758 | 17760 | 2.67ms | 8.59ms | 15.63ms | 22.04ms | 0 |
| redis | aof-always | 64 | 1024 B | 12725 | 12725 | 3.98ms | 10.70ms | 17.27ms | 25.88ms | 0 |
| redis | aof-everysec | 1 | 128 B | 2835 | 2835 | 0.28ms | 0.96ms | 1.47ms | 1.47ms | 0 |
| redis | aof-everysec | 1 | 1024 B | 2672 | 2672 | 0.29ms | 1.08ms | 1.50ms | 1.51ms | 0 |
| redis | aof-everysec | 16 | 128 B | 19685 | 19686 | 0.77ms | 1.42ms | 2.00ms | 3.17ms | 0 |
| redis | aof-everysec | 16 | 1024 B | 16240 | 16241 | 0.90ms | 1.77ms | 3.65ms | 5.42ms | 0 |
| redis | aof-everysec | 64 | 128 B | 38032 | 38034 | 1.40ms | 3.25ms | 6.32ms | 9.11ms | 0 |
| redis | aof-everysec | 64 | 1024 B | 27136 | 27139 | 1.85ms | 5.29ms | 8.99ms | 13.31ms | 0 |
| redis | off | 1 | 128 B | 2787 | 2787 | 0.28ms | 1.03ms | 1.48ms | 1.49ms | 0 |
| redis | off | 1 | 1024 B | 2684 | 2684 | 0.29ms | 1.07ms | 1.49ms | 1.49ms | 0 |
| redis | off | 16 | 128 B | 19582 | 19583 | 0.81ms | 1.40ms | 1.83ms | 2.98ms | 0 |
| redis | off | 16 | 1024 B | 17659 | 17659 | 0.91ms | 1.47ms | 2.20ms | 3.61ms | 0 |
| redis | off | 64 | 128 B | 51226 | 51227 | 1.06ms | 2.34ms | 4.38ms | 6.26ms | 0 |
| redis | off | 64 | 1024 B | 36006 | 36009 | 1.46ms | 3.78ms | 6.58ms | 9.51ms | 0 |

**This is not full semantic equivalence.** Redis acknowledges `XADD` after
appending to its AOF under `appendfsync always`; Rail acknowledges after its
own fsync. Redis consumer acks (`XACK`) are persisted only through the same
AOF; Rail's consumer progress is checkpointed every 100 ms. The protocols
differ (RESP over one TCP connection pool vs gRPC/HTTP2), and Redis keeps the
whole stream in memory.

**The disk path is not matched either.** Redis ran inside Docker Desktop's
Linux VM, and its fsync goes to the VM's virtual disk. Rail ran natively and
its fsync is `F_FULLFSYNC`. We cannot verify that a VM fsync reaches the SSD
with the same guarantee, and the numbers suggest it is much cheaper: Redis
`aof-always` with 1 producer has a 0.74 ms p50, a quarter of Rail's 3 ms.
To separate the two effects, Rail was also run inside the same VM (next
section).

### Same-VM comparison: Rail and Redis both inside Docker Desktop

To compare like with like, both systems were also run **inside the Docker
VM** (Linux 6.10.14-linuxkit, 8 vCPUs, 3.8 GiB; overlay/ext4 on the VM's
virtual disk), each with the bench client in a container next to it, so
neither pays for Docker's host port forwarding and both fsync to the same
virtual disk. 1 KiB payloads, same method (5 × 30 s, median).

- Rail: `raild` and `bench` in one `golang:1.27.4-alpine` container, data
  on a Docker volume.
- Redis: `bench` in a container on the compose network, talking to
  `redis:6379`. The `off` rows used `-redis-maxlen 200000` (approximate
  stream trimming) because the untrimmed run got Redis OOM-killed (BUGS.md
  B8); consume msgs/s equals publish msgs/s in every row, so no unconsumed
  entry was trimmed. The `aof-always` rows are untrimmed.

Rail in the VM:

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| rail | always | 1 | 1024 B | 1274 | 1274 | 0.47ms | 2.04ms | 4.18ms | 6.24ms | 0 |
| rail | always | 16 | 1024 B | 6934 | 6935 | 1.79ms | 5.45ms | 9.84ms | 12.23ms | 0 |
| rail | always | 64 | 1024 B | 19242 | 19244 | 2.73ms | 7.86ms | 12.60ms | 14.70ms | 0 |
| rail | batch | 1 | 1024 B | 140 | 140 | 7.00ms | 8.54ms | 10.57ms | 12.36ms | 0 |
| rail | batch | 16 | 1024 B | 2456 | 2457 | 6.24ms | 7.68ms | 8.66ms | 10.69ms | 0 |
| rail | batch | 64 | 1024 B | 9959 | 9961 | 6.22ms | 7.63ms | 8.79ms | 10.55ms | 0 |
| rail | never | 1 | 1024 B | 10579 | 10579 | 0.09ms | 0.13ms | 0.29ms | 0.78ms | 0 |
| rail | never | 16 | 1024 B | 53007 | 53008 | 0.26ms | 0.56ms | 1.45ms | 1.98ms | 0 |
| rail | never | 64 | 1024 B | 81651 | 81654 | 0.68ms | 1.65ms | 2.97ms | 4.17ms | 0 |

Redis in the VM:

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| redis | aof-always | 1 | 1024 B | 1556 | 1556 | 0.47ms | 1.47ms | 3.42ms | 3.41ms | 0 |
| redis | aof-always | 16 | 1024 B | 12915 | 12915 | 1.06ms | 2.22ms | 3.92ms | 5.75ms | 0 |
| redis | aof-always | 64 | 1024 B | 35402 | 35403 | 1.56ms | 3.87ms | 6.63ms | 9.79ms | 0 |
| redis | off | 1 | 1024 B | 13985 | 13985 | 0.07ms | 0.09ms | 0.12ms | 0.13ms | 0 |
| redis | off | 16 | 1024 B | 99923 | 99923 | 0.15ms | 0.27ms | 0.39ms | 0.66ms | 0 |
| redis | off | 64 | 1024 B | 143178 | 143183 | 0.44ms | 0.65ms | 0.90ms | 1.71ms | 0 |

Side by side (publish msgs/s, p50 / p99):

| producers | Rail `always` | Redis `aof-always` | Rail `never` | Redis `off` |
|---|---|---|---|---|
| 1 | 1,274 (0.47 / 4.18 ms) | 1,556 (0.47 / 3.42 ms) | 10,579 (0.09 / 0.29 ms) | 13,985 (0.07 / 0.12 ms) |
| 16 | 6,934 (1.79 / 9.84 ms) | 12,915 (1.06 / 3.92 ms) | 53,007 (0.26 / 1.45 ms) | 99,923 (0.15 / 0.39 ms) |
| 64 | 19,242 (2.73 / 12.60 ms) | 35,402 (1.56 / 6.63 ms) | 81,651 (0.68 / 2.97 ms) | 143,178 (0.44 / 0.90 ms) |

What this shows:

- **The disk path explains most of the native gap.** Inside the VM, Rail
  `always` with 1 producer has a 0.47 ms p50 (vs 3 ms natively with
  `F_FULLFSYNC`) — the same as Redis `aof-always`. So the native-Rail vs
  Docker-Redis table above mostly compares two different fsyncs. Whether the
  VM's fsync is as durable as `F_FULLFSYNC` is not something we can verify
  here.
- **On the same disk, Redis is 1.2× (1 producer) to 1.9× (16–64 producers)
  faster at matched durability, with lower tail latency.** Reasons, from the
  profiles and the designs:
  - Redis writes and fsyncs its AOF once per event-loop iteration, covering
    every client served in that iteration, before replying. Rail `always`
    also shares fsyncs, but each record is a separate `write(2)` under the
    log mutex, and waiting publishers wake through a channel and the Go
    scheduler.
  - Per-request protocol cost: one gRPC/HTTP2 call per publish (HTTP/2
    frames, headers, per-RPC allocations — the top of Rail's allocation
    profile) vs a compact RESP command.
  - Consumers: Redis serves `XREADGROUP` from memory and blocks server-side
    until data arrives; Rail reads records back from the file (page cache)
    with a CRC check, and its consumers poll (1 ms sleep when empty) because
    long polling is out of scope.
  - Redis keeps the whole stream in RAM (it was OOM-killed when the stream
    was not trimmed); Rail keeps only an 8-byte-per-record index in memory
    and the data on disk.
- Rail `batch` (5 ms timer) in the VM: 140 / 2,456 / 9,959 msgs/s — again
  below `always`, for the reason explained above (timer + fsync per cycle).

### Recovery time and index memory

`bench -mode recovery`: write N records of 128 B with `fsync=never`, close,
then open the log 5 times and report the median open time; "index heap" is
the heap growth of one open (after GC), which is almost all the index.

| records | file size | open, fsync=never (scan only) | open, fsync=always (scan + 1 fsync) | index heap | 8 B x records |
|---|---|---|---|---|---|
| 10000 | 1.4 MiB | 500µs | 500µs | 0.10 MiB | 0.08 MiB |
| 100000 | 14.5 MiB | 4.4ms | 4.3ms | 0.84 MiB | 0.76 MiB |
| 1000000 | 145.0 MiB | 45.9ms | 46ms | 8.06 MiB | 7.63 MiB |

- **Index memory is ~8.5 bytes per record**: one `int64` file position per
  record plus slice growth slack. 1M records → 8 MiB; 100M records would be
  ~800 MiB, which is why real brokers use sparse indexes (DESIGN.md §1).
- **Startup is a full scan**: O(file size). 145 MiB took 46 ms, about
  3 GiB/s — but the file had just been written, so it was in the page cache.
  A cold start after a reboot would be bounded by the SSD's read speed
  instead. These are warm-cache numbers.
- The one extra fsync after recovery (`always`) costs nothing measurable
  here because the file had nothing unsynced left.

### Profiling pass (pprof)

`raild -pprof` serves `/debug/pprof/` on the metrics address. Profiles were
taken during bench runs with 64 producers (CPU profile: 15 s).

**`fsync=never`, 128 B (CPU-bound path).** 94k msgs/s during profiling. Top
of the CPU profile: syscalls 51% of samples. By caller: `os.(*File).Write`
from `storage.(*Log).write` 28%, gRPC's socket writes 13%, socket reads 9%;
the rest is scheduler and gRPC overhead. Each record costs one `write(2)`
of ~150 bytes (~9 µs of CPU each on APFS), made **under the log mutex**, so
appends are serialized on it: ~100k records/s is the ceiling. Allocation
profile: dominated by gRPC per-RPC overhead (`operateHeaders`, HTTP/2
frames). In-use heap: 67% is the storage index (`Log.write` appending to
`index`). Not fixed: the cure is write coalescing (buffer records and write
many per syscall), which changes the storage code's simplest invariant
("`appendedEnd` = records in the file") for the unsafe policy only.

**`fsync=always`, 1 KiB — the biggest bottleneck, fixed (BUGS.md B7).**
Throughput barely grew with producers (341 → 653 msgs/s from 1 to 64) and
p50 publish latency was 101 ms while end-to-end p99 was only 18 ms:
records became durable fast, but publishers were told late. A CPU profile
can't show this (the time is spent *waiting*), so the clue came from the
metrics and the latency mismatch. Cause: every appender called `flush()`
and, after queuing on `syncMu`, fsynced again whenever any newer record
existed, even though its own record was already durable — nearly one fsync
per publish, and each publisher waited behind a queue of them. Fix:
`flush(need)` returns immediately once the caller's record is durable.

Before/after (5 s warm-up, 30 s runs, **median of 3**):

Before:

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| rail | always | 1 | 1024 B | 341 | 341 | 2.99ms | 4.79ms | 6.87ms | 8.06ms | 0 |
| rail | always | 16 | 1024 B | 431 | 432 | 41.00ms | 51.09ms | 56.25ms | 13.31ms | 0 |
| rail | always | 64 | 1024 B | 653 | 655 | 101.34ms | 176.99ms | 185.15ms | 18.06ms | 0 |

After:

| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |
|---|---|---|---|---|---|---|---|---|---|---|
| rail | always | 1 | 1024 B | 346 | 346 | 2.99ms | 4.24ms | 6.31ms | 7.52ms | 0 |
| rail | always | 16 | 1024 B | 2673 | 2674 | 5.91ms | 9.60ms | 13.00ms | 15.18ms | 0 |
| rail | always | 64 | 1024 B | 8922 | 8924 | 6.87ms | 11.77ms | 15.01ms | 17.17ms | 0 |

At 64 producers: **653 → 8,922 msgs/s (13.7×)**, p50 101 ms → 6.9 ms.
(The 5-repetition matrix above was measured after the fix.)

**`fsync=batch`, 64 producers, 1 KiB.** From `/metrics` during the run:
2,286 fsyncs averaging 3.4 ms, 63.3 records per fsync (all 64 producers).
Throughput ≈ 63 records / (5 ms timer + 3.4 ms fsync) ≈ 7.5k msgs/s, matching
the measured 7,090. Not changed: the spec defines the interval; a shorter
`-batch-interval` or starting the timer when the previous fsync starts would
remove most of the 5 ms (DECISIONS D31).
