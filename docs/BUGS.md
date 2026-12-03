# Bugs

Real bugs found while building Rail, how they showed up, and the fix. Every fix
has a regression test.

## B1. Fsync-ordering test hung instead of failing

**Symptom:** while mutation-testing (moving `durableEnd = boundary` *before*
the fsync in `Log.flush`), `TestBlockedFsync` hung for the full test timeout
instead of failing.

**Cause:** the test failed with `t.Fatalf` before unblocking the fake
`Sync`. The cleanup then called `Log.Close`, whose final flush waited on the
still-blocked fake `Sync` forever.

**Fix:** the test registers `t.Cleanup(unblock)` right after opening the log.
Cleanups run in reverse order, so the fake fsync is released before `Close`
runs, and a broken implementation now fails in milliseconds. The regression
check is the mutation itself: with the bug re-introduced, the test fails
with "Append returned before fsync finished".

## B2. Second `Broker.Close` panicked

**Symptom:** the first broker test that closed a broker explicitly and then
again from `t.Cleanup` panicked with "close of closed channel".

**Cause:** `Close` closed the checkpoint worker's stop channel every time it
was called.

**Fix:** `Close` runs its body once (`sync.Once`) and later calls return
the first result. Regression test: `TestCloseTwice`.

## B3. Concurrent-lease test raced with its own workers

**Symptom:** `TestOneValidLeaseUnderConcurrentConsumers` failed with "no
stats for t/g" (and once panicked with index out of range in a worker).

**Cause:** two test bugs. (1) The main goroutine looked the group up before
any worker had called `Consume`, so it didn't exist yet. (2) When the main
goroutine failed, the broker was closed by cleanup while workers were still
running; their `Ack` calls returned an error and a nil result slice, which
they indexed.

**Fix:** create the group before starting workers; workers check errors;
a `t.Cleanup` stops and waits for workers before the broker closes. The
test also first failed because abandoned messages were (correctly)
dead-lettered after 3 attempts; it now sets a high `MaxAttempts`.

## B4. Ledger validation reported the wrong problem for unknown types

**Symptom:** `TestParseEvent/unknown_type` got "fee is only allowed on
payment.captured" for an event with type `payment.teleported` and a fee.

**Cause:** `Event.validate` checked the fee rule before the type.

**Fix:** validate the type first. Regression: the `unknown type` row of
`TestParseEvent`.

## B5. Ledger tests pulled Prometheus into the ledger module

**Symptom:** `go build github.com/prithvihouse/rail/cmd/raild` run from the
ledger module failed with missing `go.sum` entries for Prometheus; adding
them would have made the ledger module list broker-only dependencies.

**Fix:** the test helper finds the core module's directory with
`go list -m -f {{.Dir}}` and builds `./cmd/raild` there. Regression: `make
ledger-test` with a `ledger/go.sum` that has no Prometheus entries.

## B6. Crash-harness defects found while validating the harness

Found before any result was recorded; listed because each would have
weakened or confused the results:

- The checkpoint workload skipped some messages on every attempt, so they
  hit max-attempts and were dead-lettered (correct broker behavior). The
  harness then reported a checkpoint covering a "never acked" offset. Fixed:
  only first attempts are skipped.
- With 60 s leases on skipped messages, `committed` stopped moving and the
  checkpoint failpoint rarely fired (1 of 4 trials). Fixed: 50 ms leases in
  the crash phase.
- gRPC's default 1 s reconnect backoff made each trial ~2 s slower. Fixed
  with a 10 ms base backoff.
- `ledgercrash` called `CombinedOutput` on a command whose stdout was
  already redirected. Fixed by using `Run`.

Each harness was also checked against a deliberately broken build: recovery
that drops the last 20 records (the broker harness reported missing
acknowledged offsets in the first trial), and a consumer that acks before
committing (the ledger harness reported missing events).

## B7. `fsync=always` made every publisher wait in a queue of fsyncs

**Found by:** the Phase 6 profiling pass. With 64 producers and 1 KiB
payloads, `always` reached only 653 msgs/s with a 101 ms p50 publish latency,
while end-to-end latency (publish → consume) was only 18 ms at p99: records
became durable quickly, but publishers heard about it late.

**Cause:** under `always`, every `Append` called `flush()`, which queues on
`syncMu`. When an appender finally got the lock, its own record had usually
been made durable by an earlier flush, but if *any* newer record was waiting,
it fsynced again. So each publisher waited behind roughly one fsync per
queued publisher, and nearly every append cost an fsync (607 fsyncs for 640
appends in the regression test).

**Fix:** `flush(need)` takes the exclusive end the caller is waiting for and
returns at once if `durableEnd >= need`. Concurrent appenders now share
fsyncs (natural group commit). Regression tests:
`TestFlushSkipsWhenAlreadyDurable`, `TestAlwaysSharesFsyncs`; both fail on
the old code.

**Before/after** (macOS, Apple M2, APFS; 1 KiB payloads, 4 consumers, 5 s
warm-up, 30 s runs, median of 3):

| producers | before msgs/s | after msgs/s | before p50 | after p50 | before p99 | after p99 |
|---|---|---|---|---|---|---|
| 1 | 341 | 346 | 2.99 ms | 2.99 ms | 6.87 ms | 6.31 ms |
| 16 | 431 | 2673 | 41.00 ms | 5.91 ms | 56.25 ms | 13.00 ms |
| 64 | 653 | 8922 | 101.34 ms | 6.87 ms | 185.15 ms | 15.01 ms |

## B8. Redis was OOM-killed during the in-network benchmark

**Symptom:** the Redis Streams benchmark run from a container on the compose
network stopped after one `off` row with `lookup redis: no such host`;
`docker inspect` showed the Redis container `OOMKilled=true`, exit 137.

**Cause:** Redis keeps the entire stream in memory. Without Docker's
port-forwarding overhead, `off` mode published fast enough to fill the
Docker VM's 3.8 GiB within a 35 s run (the benchmark never trims, to match
Rail, which keeps everything on disk).

**Fix:** `bench -redis-maxlen N` trims the stream approximately
(`XADD MAXLEN ~ N`). Off by default, so `make bench` is unchanged; the
in-network `off` run used `-redis-maxlen 200000` (~200 MiB of 1 KiB
payloads), far more than the consumer backlog, so no unconsumed entry is
trimmed. RESULTS.md marks which runs were trimmed. No regression test: this
is a benchmark configuration limit, not a code path in Rail.
