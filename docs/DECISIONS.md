# Decisions

Design choices made while building Rail, with the trade-offs. Newest at the bottom.

## D1. Pinned code generators, committed output

`protoc` 36.2, `protoc-gen-go` v1.36.12 and `protoc-gen-go-grpc` v1.6.2 are
pinned in the Makefile and installed into `.tools/` (git-ignored) by
`make tools`. The generated code in `api/gen` is committed so the project
builds with only the Go toolchain.

## D2. Truncate a torn final record; refuse to start on a bad middle record

**Chosen:** on startup, a bad record (cut short, impossible length, CRC
mismatch) is treated as a torn final write and truncated if the bytes from
its start to end-of-file are at most one maximum record (24 + 1 MiB + 4 KiB).
Anything bigger fails startup unless `-repair` is given.

**Why it is safe:** a record is acknowledged only after fsync succeeds, and
the failure model assumes fsync is honored. A crash can therefore only tear
records that were never acknowledged, and only at the end of the file.
Corruption of acknowledged data is media corruption, which is outside the
guarantees.

**Rejected alternative:** fail startup on *any* complete record with a bad
CRC, even the last one. That is stricter (it would notice a bit-flip in the
final record) but it turns every ordinary crash during a write into an
outage that needs a human, for no gain under the failure model: a complete
final record with a bad CRC is far more likely to be a torn multi-block write
than media corruption.

**Never** silently delete data in the middle of the log: `-repair` exists,
but it logs loudly that acknowledged data may be lost.

## D3. `fsync=never` sets `durableEnd = appendedEnd` immediately

Under `never` there is no fsync, so "durable" has no meaning. To keep one code
path for readers and consumers, `durableEnd` simply tracks `appendedEnd` and
acts as the visibility mark. Stats still call it `durable_end`; the README
labels `never` as unsafe everywhere.

## D4. The group-commit flusher sleeps until a record is waiting

The flush goroutine waits for a "kick" from the first append, then fsyncs
after `-batch-interval` or as soon as `-batch-size` records are waiting. A
free-running ticker would wake 200 times a second per topic even when idle.
Trade-off: the first record of a burst always waits a full interval (up to
5ms) instead of 0–5ms.

## D5. Under `always`, the appender runs the flush itself

There is no flush goroutine under `always`. Each appender writes under `mu`,
releases it, then calls `flush()`, which is serialized by `syncMu`. If several
appenders are waiting, one fsync can cover all of their records (the others
find nothing left to flush). Every append is still followed by an fsync that
covers it before its response.

## D6. New log files are created with temp file + rename

The 16-byte header is written to `log.tmp`, fsynced, renamed to `log`, and the
directory is fsynced. So a log file that exists always has a complete header,
and "missing magic" really means corruption (startup fails) rather than a
crash during topic creation.

## D7. After any write/fsync failure, nothing more becomes durable

If a write fails while another goroutine's fsync is running, that fsync's
result is ignored even if it succeeds: the waiters get errors. This can turn
a record that was in fact synced into an error response, which is allowed
(an error never promises the record was not saved) and keeps the rule simple:
once failed, the log never advances `durableEnd` again.

## D8. CRC is checked on every read, not only during recovery

Reads parse and verify each record. It costs a CRC32-C pass per read (fast,
hardware-accelerated) and turns silent media corruption into an error
instead of a corrupted payload handed to a consumer.

## D9. Metric names carry a `rail_` prefix

The spec lists `published_total`, `fsync_duration` and so on. They are
exported as `rail_published_total`, `rail_fsync_duration_seconds`, etc.
A namespace prefix is the Prometheus convention and avoids clashing with
other exporters scraped by the same Prometheus. Durations are in seconds,
also by convention.

## D10. Internal (DLQ) topics do not count toward the topic limit

If creating a DLQ topic could fail with `ResourceExhausted`, a poison message
would be stuck in its source group forever. DLQ topics are already bounded:
at most `topics × groups per topic` of them.

## D11. An oversized payload is `ResourceExhausted`, not `InvalidArgument`

The spec lists the max payload as a limit, and every publish-side limit
returns `ResourceExhausted`. The size is also configurable (`-max-payload`),
which makes it a limit rather than a format rule.

## D12. Shutdown order

1. `BeginShutdown`: every new RPC gets `Unavailable`.
2. `grpc.GracefulStop` runs in the background (stops accepting connections,
   waits for running RPCs).
3. `Broker.Close(ctx)`: closes every log in parallel. Each close does a
   final flush, so every waiting publisher is resolved with success or an
   error. If the deadline passes first, the log is marked failed and the
   remaining waiters get `Unavailable`.
4. Checkpoints are persisted, files closed, the data-dir lock released.
5. If RPCs are still running at the deadline, `grpc.Stop` cuts them off.

## D13. `Read` and `Consume` with `max_messages = 0` mean "the maximum"

Zero is the protobuf default, so a client that forgets the field still gets
a useful answer (up to 100 messages) rather than an empty one.
