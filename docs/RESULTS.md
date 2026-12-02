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
