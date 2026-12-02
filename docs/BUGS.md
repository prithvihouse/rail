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
