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

## D14. Attempt counts live in memory and reset on restart

`-max-attempts` (default 3) counts deliveries within one broker lifetime.
After a restart every redelivered message starts again at attempt 1, so a
poison message can be delivered up to 3 times per restart. Persisting
attempt counts would need a write per delivery (or per nack), which costs
far more than the rare extra redeliveries after a crash.

## D15. After a restart, everything from the persisted `committed` is redelivered

Only `committed` is checkpointed, not the out-of-order `acked` set. So a
message acked above a gap (e.g. 4 acked while 3 was still in flight) is
delivered again after a restart. This is allowed by at-least-once delivery
and keeps the checkpoint a fixed 12-byte file.

## D16. Dead-lettering happens lazily inside `Consume`

There is no background goroutine per group. When `Consume` finds an expired
lease that has reached `-max-attempts`, it marks the entry `dying` (its
handle is removed, so it can't be acked or redelivered), releases the group
lock, writes the DLQ envelope and waits for it to be durable, then marks the
source done. If the DLQ write fails, `dying` is cleared and the next
`Consume` retries. Trade-off: a group nobody consumes never dead-letters its
expired messages — but nobody is waiting on that group either.

The DLQ write uses `context.WithoutCancel`, so a consumer that gives up on
its `Consume` call can't abort a half-done dead-letter move.

## D17. Checkpoint file format

`data/<topic>/groups/<group>.offset` holds `[committed uint64][crc32c
uint32]`, big-endian, 12 bytes. The CRC turns a torn or edited file into
"malformed checkpoint" at startup instead of a silently wrong offset.
Leftover `.tmp` files from a crash before rename are ignored.

## D18. `Ack`/`Nack` on a group that doesn't exist returns `unknown` per handle

Not `NotFound`: from the client's point of view the handles are simply not
valid in that group, which is exactly what `unknown` means. A missing
*topic* is still `NotFound`.

## D19. `depth` = durable messages not yet done

`depth = durableEnd - committed - len(acked above committed)`. It counts
messages that are waiting, leased, or expired, and excludes acked and
dead-lettered ones. It is exported as the `rail_group_depth` gauge, updated
by the checkpoint worker each tick.

## D20. `Consume` reads payloads while holding the group lock

Reading records under the group lock keeps the delivery logic in one
critical section (pick offsets, check byte budget, assign leases). It only
blocks other calls on the same group, and reads hit the page cache almost
always. A two-phase design (pick under lock, read, re-lock and validate)
would be faster under heavy contention but much harder to get right.

## D21. Crash-test harness: fresh data dir per trial, gRPC-only checks

Each trial starts from an empty data directory so trials are independent and
a failure's data dir can be kept for inspection. The harness checks through
the public gRPC API, plus reading one checkpoint file from disk (to compare
"what is on disk" with "what the restarted broker reports"). Trials pick
their scenario from an RNG seeded with (seed, trial number), so `-start i
-iter 1` replays the same scenario and parameters (not the same thread
timing).

## D22. Malformed ledger events are nacked, not acked-and-logged

The spec says malformed events are never acked. Nacking (rather than letting
the lease expire) sends them to the DLQ after 3 quick attempts instead of 3
lease timeouts. An operator then sees them in `__dlq.payments~ledger` with
the original payload and attempt count.

## D23. One transaction and one ack per event

The consumer applies and acks each message individually. Batching several
events per transaction (and acking them together after commit) would be
faster, but one event per transaction keeps each event's fate independent: a
bad event can't roll back good ones, and the commit-then-ack story is
visible in ten lines of code.

## D24. Settlement events carry `merchant_id: "network"`

Every event must have a `merchant_id`, but a settlement batch comes from the
card network and covers many merchants. The fixture generator uses the fixed
value `network`; the ledger ignores `merchant_id` for settlements.

## D25. The fixture generator never makes a merchant balance negative

Refunds that would exceed the merchant's current payable balance are
dropped while generating. Reconciliation flags a negative merchant balance
as suspicious, so clean fixtures must never produce one; then the injected
bank problems are the only findings, which is what the reconciliation test
asserts.

## D26. Ledger tests run the real `raild` binary

The ledger may talk to Rail only through the public gRPC client. Its tests
build `raild` (inside the core module's directory, so the broker's
dependencies never enter `ledger/go.sum`) and run it as a process, exactly
like production. The ledger crash test runs `raild` with
`-max-attempts 1000000`: killing the consumer 200 times expires leases over
and over, and valid events must not be dead-lettered for that.

## D27. Ledger tests isolate themselves in a schema each

Each test creates a random schema (`t_<hex>`), runs migrations into it via
`search_path`, and drops it at the end. Tests can run in parallel against one
database, and the append-only triggers never get in the way of cleanup
(`DROP SCHEMA ... CASCADE` doesn't fire row triggers).

## D28. Benchmark design

- **Closed loop**: each producer sends its next publish only after the
  previous one returned. Open-loop load is out of scope.
- **Fresh broker per run**: every repetition starts a new `raild` (or flushes
  Redis) so earlier runs' data and page cache state don't carry over.
- **Consumers**: 4 consumer goroutines, batches of up to 100, acking each
  batch. Rail has no long polling, so an empty Consume sleeps 1 ms before
  retrying; Redis uses `XREADGROUP ... BLOCK 100`.
- **Payloads**: fixture payment events (JSON) padded or cut to 128 B / 1 KiB.
  The first 8 bytes carry the send time, for end-to-end latency.
- **What is counted**: only operations that both start and finish inside the
  30 s window; end-to-end latency only for messages sent inside it.
- **Median of 5** for each metric independently (so a row's p99 and its
  throughput may come from different repetitions).
- **Redis runs in Docker** (the compose service), Rail runs natively. On
  macOS, Docker runs a Linux VM, and an fsync inside it goes to the VM's
  virtual disk. We can't verify that it reaches the SSD with the same
  guarantee as Rail's `F_FULLFSYNC`, so "matched durability" is matched in
  configuration, not proven on this machine. RESULTS.md says so, and also
  reports a same-VM run of both systems (each with its bench client in a
  container next to it) so the comparison can be read like for like.

## D29. `-pprof` is off by default and shares the metrics listener

Profiling endpoints expose internals and cost CPU while a profile is taken.
They are only mounted when `-pprof` is given, and only on the metrics address
(127.0.0.1 by default), so no new port is opened.

## D30. Docker image: distroless, non-root, 0.0.0.0 inside the container only

The image is built with `CGO_ENABLED=0` and runs on
`distroless/static:nonroot`. Inside a container, `raild` must listen on
`0.0.0.0` for Docker's port forwarding to reach it; compose publishes the
ports on `127.0.0.1` only.

## D31. The group-commit timer starts when a record is waiting

The batch flusher sleeps until a record is written, then waits
`-batch-interval` (or until `-batch-size` records wait) and fsyncs. Records
written during an fsync wait for the next cycle, so with a closed-loop load a
cycle is interval + fsync time (≈ 8.4 ms on the test Mac), and `batch` comes
out slower than `always` there (RESULTS.md).

Alternative not chosen: start the next interval when the previous fsync
*started*, so cycles are max(interval, fsync time). That would recover most
of the 5 ms, but the current form is the simplest reading of "sync every
batch-interval", is easy to reason about, and the benchmark already shows
the trade-off clearly. Users who want lower latency can use `always`, which
shares fsyncs among concurrent publishers (after BUGS.md B7), or a smaller
`-batch-interval`.

## D32. The `never` write-syscall ceiling is documented, not fixed

Under `never`, each record is one `write(2)` under the log mutex (~9 µs on
APFS), which caps throughput near 100k records/s. Coalescing writes would
raise it, but `never` is a benchmark-only, unsafe policy and the change would
complicate the storage code the owner reads line by line.
