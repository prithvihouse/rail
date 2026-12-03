# Rail design

Rail is a single-node, durable message broker with at-least-once delivery.
This document describes how it works and why. Trade-offs and alternatives
are recorded in [DECISIONS.md](DECISIONS.md); measured numbers are in
[RESULTS.md](RESULTS.md).

```mermaid
flowchart LR
    subgraph clients
      P[producers] 
      C[consumers]
      L[ledger consumer]
    end
    P -->|Publish| S
    C -->|Consume / Ack / Nack| S
    L -->|Consume / Ack / Nack| S
    subgraph raild
      S["internal/server<br/>gRPC handlers"] --> B["internal/broker<br/>topics, groups, leases,<br/>checkpoints, DLQ, limits"]
      B --> ST["internal/storage<br/>one append-only log per topic"]
      B -. hooks .-> M["internal/metrics<br/>/metrics"]
    end
    ST --> D[("data/&lt;topic&gt;/log")]
    B --> K[("data/&lt;topic&gt;/groups/&lt;group&gt;.offset")]
    L --> PG[("PostgreSQL ledger")]
```

## 1. Log file format

One file per topic: `data/<topic>/log`.

```
file header (16 B):  "RAIL_LOG" (8) | format_version u16 = 1 | reserved (6)
record:              offset u64 | timestamp_unix_nano i64 | payload_len u32 | crc32c u32 | payload
```

- Big-endian. CRC-32C (Castagnoli) covers offset, timestamp, length and
  payload, so a torn header is caught as well as a torn payload.
- Offsets start at 0 and increase by exactly 1; recovery rejects a gap.
- Payload limits: 1 MiB for clients, 1 MiB + 4 KiB for internal records (DLQ
  envelopes). Recovery treats a larger length field as corruption, so a
  damaged length can never make Rail allocate or read gigabytes.
- A new log is created as `log.tmp` (header, fsync), renamed to `log`, and the
  directory fsynced: a log that exists always has a full header.
- **Index**: `[]int64` of file positions indexed by offset, rebuilt by a full
  scan at startup. Reads use `ReadAt` (`pread`), so they don't move a shared
  file offset and can run concurrently with appends.

### Index cost and how to shrink it

The dense index costs 8 bytes per record (plus slice growth slack) and a
full-file scan at startup: O(records) memory and O(bytes) startup time (see
the recovery experiment in RESULTS.md). Two standard fixes, not implemented:

- **Sparse index**: keep a position for every Nth record (or every 4 KiB of
  file). To find offset `o`, jump to the nearest indexed position at or below
  it and scan forward at most N records. Memory drops by N×; reads pay a short
  sequential scan, usually within the page cache. Kafka's `.index` files work
  this way.
- **Segmented logs**: split a topic into segment files of, say, 128 MiB each,
  named by their first offset. Only the last (active) segment can have a torn
  tail, so recovery scans only it; older, sealed segments can store their
  sparse index on disk next to them and load it lazily. Segments also make
  retention cheap (delete whole old files), which a single growing file can't
  do.

## 2. High-water marks

Each log has two exclusive marks: `appendedEnd` (records written to the file)
and `durableEnd` (records covered by a successful fsync). Record `o` exists if
`o < appendedEnd` and is durable if `o < durableEnd`; always
`0 <= durableEnd <= appendedEnd`. An empty log is `0/0`; there is no "-1" and
no unsigned underflow.

- A Publish response is sent only once its offset is below `durableEnd`.
- `Read` and `Consume` see only offsets below `durableEnd`, so no reader can
  observe a record that could vanish in a crash.
- Under `fsync=never`, `durableEnd` follows `appendedEnd` immediately and only
  means "visible" (DECISIONS D3).

## 3. Recovery

On startup each log is scanned from the header to the end.

| Condition | Behavior |
|---|---|
| Missing/wrong magic or unsupported version | fail startup |
| Valid record with an out-of-sequence offset | fail startup |
| Bad record (cut short, impossible length, CRC mismatch) with at most one max record (24 B + 1 MiB + 4 KiB) after its start | torn final write: truncate there, fsync, log loudly, `recovery_truncations_total++` |
| Bad record with more than that after it | fail startup: corruption in the middle |
| `-repair` | truncate at the first bad record, logging that acknowledged data may be lost |
| A consumer checkpoint points past the recovered end | fail startup naming the group; checkpoints are never edited |

Truncating a torn tail is safe under the failure model: a record is
acknowledged only after fsync succeeded, and fsync is assumed honored, so a
bad final record was never acknowledged (DECISIONS D2).

After recovery under a safe policy the log is **fsynced before**
`durableEnd = appendedEnd`. After a process crash, recovered records may exist
only in the page cache; serving them before they are synced could let a
consumer see data that a later power loss erases.

A data-directory lock (`flock` on `data/LOCK`, non-blocking) stops a second
broker from opening the same logs. The kernel releases it when the process
dies, so a crash never leaves a stale lock.

## 4. Durability, group commit and lock ordering

`-fsync` selects the policy:

- `always`: after writing, the appender calls `flush()` itself. Flushes are
  serialized by `syncMu`; concurrent appenders can share one fsync.
- `batch` (group commit): a single flusher goroutine per log owns fsync. It
  sleeps until a record is waiting, then waits `-batch-interval` more (or
  less, if `-batch-size` records are waiting first) and fsyncs everything
  written so far. Many publishers share one fsync. Records written *during*
  an fsync wait for the next cycle, so a cycle is roughly batch-interval +
  fsync time.
- `never`: no fsync at all. Unsafe; benchmarks only.

`flush()`:

1. take `syncMu`;
2. under `mu`, capture `boundary = appendedEnd`; release `mu`;
3. `fsync` (no locks held that appenders or readers need);
4. under `mu`, if the fsync succeeded and the log hasn't failed,
   `durableEnd = boundary`, then close-and-replace `durableCh` to wake every
   waiter.

Appenders write under `mu`, **release it**, then wait on `durableCh` (or their
context). Nobody waits for an fsync while holding `mu`.

**Lock ordering** (never acquire in the other order):

```
broker.mu (topic map)  →  topic.mu (group map)  →  group.mu
storage: syncMu  →  mu
```

`group.mu` may be held while calling `Log.Read` (which takes the log's `mu`
briefly) but never while waiting for an fsync: the DLQ append happens after
the group lock is released.

**Failures.** On any short write, write error or fsync error the log is marked
failed: every waiting publisher gets an error, `storage_errors_total` is
incremented and further writes are rejected with `Unavailable` until a
restart runs recovery. After a failed fsync the kernel may have dropped the
dirty pages and cleared the error, so retrying could "succeed" without the
data reaching disk.

**Shutdown** (SIGINT/SIGTERM): new RPCs get `Unavailable`; gRPC
`GracefulStop` runs in the background; every log is closed in parallel (final
flush, every waiter resolved with success or error); if
`-shutdown-timeout` (10 s) passes first, the remaining waiters get
`Unavailable`; then checkpoints are persisted, files closed and the lock
released.

Creating or renaming files and directories is followed by an fsync of the
parent directory.

## 5. Consumer groups and receipt handles

Per (topic, group), under `group.mu`:

- `committed`: every offset below it is done.
- `next`: next offset never delivered to this group.
- `inFlight`: offset → {attempt, lease deadline, receipt handle}; plus
  `handles`: handle → offset.
- `acked`: offsets done out of order, at or above `committed`.

`Consume(topic, group, max, lease)` first redelivers expired leases, lowest
offset first (each gets `attempt+1` and a **new** handle; the old handle is
deleted in the same critical section), then delivers new messages from
`next`. Responses hold at most 100 messages and 4 MiB of payload, but always
at least one ready message. A receipt handle is 16 bytes from `crypto/rand`,
hex-encoded, valid only in its own topic+group, only before its deadline, and
only in the current broker process (handles live in memory).

Invariant: **at most one valid lease per message per group.** A slow
consumer whose lease expired gets `expired` (or `unknown` once the message
was redelivered) and cannot ack someone else's delivery. Duplicate
processing is still possible — the slow consumer may still be working.

`Ack` and `Nack` return `ok`, `expired` or `unknown` per handle. `Nack` sets
the deadline to now. `committed` advances over contiguous done offsets.

Expiry is lazy (a comparison during Consume/Ack/Nack/Stats); there is no
goroutine or timer per lease, and time comes from a `Clock` interface so tests
use a fake clock.

## 6. Checkpoints

One broker-wide goroutine runs every `-checkpoint-interval` (100 ms). For each
group whose `committed` differs from its last persisted value it writes
`data/<topic>/groups/<group>.offset` (12 bytes: committed u64 + CRC-32C) via
temp file → fsync → rename → fsync directory. On failure it logs, increments
`checkpoint_errors_total`, and retries next tick. `persisted_committed` moves
only after a successful write, and Stats shows both values.

On startup each checkpoint is validated (size, CRC, group name) and must not
point past the recovered log end. After a restart everything from the
persisted `committed` is redelivered, including messages that had been acked
above a gap. Attempt counts reset on restart (DECISIONS D14).

## 7. Dead-letter queue

When `Consume` finds an expired (or nacked) message that has reached
`-max-attempts` (3), it marks it `dying` (handle removed), releases the group
lock, and appends a protobuf `DeadLetter{id, source_topic, group,
source_offset, attempts, payload}` to `__dlq.<topic>~<group>`, waiting until
it is durable. Only then is the source marked done. A crash in between leaves
the source undone; it will be dead-lettered again, giving a duplicate DLQ
record with the same stable ID `<topic>/<group>/<offset>`. Duplicates are
allowed; loss is not.

Internal topics start with `__`, can be read and consumed but not published to
by clients (`PermissionDenied`), and are never dead-lettered themselves.
`~` is not allowed in public names, so DLQ names can't collide.

## 8. Limits and backpressure

| Limit | Default | When exceeded |
|---|---|---|
| Client payload / internal record | 1 MiB / 1 MiB + 4 KiB | `ResourceExhausted` |
| gRPC message (server and clients) | 8 MiB | gRPC error |
| Read/Consume response | 100 msgs, 4 MiB payload (≥1 msg) | response truncated |
| In-flight per group | 10,000 | no new deliveries |
| Uncommitted window per group (`next - committed`) | 50,000 | no new deliveries |
| Pending publishes per topic | 1,024 | `ResourceExhausted` |
| Pending publish bytes, broker-wide | 64 MiB | `ResourceExhausted` |
| Topics (public) | 100 | `ResourceExhausted` |
| Groups per topic | 50 | `ResourceExhausted` |
| Free disk (statfs, cached 1 s) | 1 GiB | `ResourceExhausted` |

When a group's in-flight or window limit is hit, acks, nacks and expired
redeliveries still work, so the group can always drain. Counters are
incremented before the check and decremented on every path, so concurrent
publishers can't overshoot.

## 9. Payments ledger

`ledger/` is a separate Go module that consumes payment events from Rail
through the public gRPC client and records them in PostgreSQL.

- Tables: `accounts`, `journal_entries` (one per money-moving event,
  `event_id UNIQUE`), `postings` (`amount_cents > 0`, side debit/credit),
  `processed_events` (`event_id` primary key), `payments` (status only).
- A deferred constraint trigger checks at COMMIT that every entry's debits
  equal its credits; triggers make `journal_entries` and `postings`
  append-only.
- Per message, one transaction: insert into `processed_events ... ON CONFLICT
  DO NOTHING`; if nothing was inserted it's a duplicate; otherwise insert the
  entry, postings and payment status. **Commit, then ack.** This turns Rail's
  at-least-once delivery into exactly-once *effects*.
- Malformed events are nacked (never acked) and reach Rail's DLQ after 3
  attempts.
- Reconciliation matches every `cash` posting to a bank line by reference and
  amount and reports matches, gaps on both sides, mismatches, duplicates, the
  trial balance and negative merchant balances.

| Event | Entry |
|---|---|
| `payment.authorized` | none (status only) |
| `payment.captured {amount, fee}` | Dr receivable amount; Cr merchant_payable:m amount−fee; Cr fee_revenue fee |
| `settlement.received {amount, batch_id}` | Dr cash; Cr receivable |
| `refund.issued {amount}` | Dr merchant_payable:m; Cr cash |
| `payout.settled {amount, payout_id}` | Dr merchant_payable:m; Cr cash |

## 10. How replication would work (description only — not built)

Rail is single-node. Replicating it across three availability zones would
look like this:

**Leader-based log replication.** Each topic (or each partition, once topics
are partitioned) has one leader and two followers, one per AZ. Producers send
to the leader. The leader appends to its log and followers pull new records
from it, appending them at the same offsets. The leader tracks each
follower's acknowledged position.

**Commit rule.** A record is *committed* (and the Publish acknowledged) when a
majority — the leader plus at least one follower, i.e. 2 of 3 — has made it
durable. The high-water mark becomes "replicated to a quorum" instead of
"fsynced locally". With a quorum, the cluster survives the loss of one AZ
without losing acknowledged data; it also means the leader could relax local
fsync (two independent copies in two AZs may be safer than one fsynced copy),
a trade-off to state explicitly.

**Leader election.** A consensus group (Raft, or an external one such as etcd)
holds the current leader and a monotonically increasing **epoch** (term). A
follower that stops hearing from the leader starts an election; it can win
only if its log is at least as up to date as a majority's, so a new leader
always has every committed record. Every replication message carries the
epoch, and a node rejects messages from an older epoch.

**Log divergence.** A deposed leader may have records that never reached a
quorum (never acknowledged). When it rejoins as a follower it truncates its
log back to the point where it agrees with the new leader, then catches up —
the replicated version of truncating a torn tail.

**Consumer state.** Committed offsets and checkpoints are replicated the same
way (e.g. as records in an internal `__offsets` topic), so a new leader knows
each group's progress. Leases and receipt handles could stay leader-local:
after failover they are simply unknown, everything since the last replicated
`committed` is redelivered, and at-least-once still holds.

**Network split.** Suppose the old leader in AZ-a is cut off from AZ-b and
AZ-c. AZ-b and AZ-c still form a majority; they elect a new leader with a
higher epoch and keep serving. The old leader can no longer reach a quorum,
so it **cannot commit** anything: its publishes time out (and some may be
written locally but never acknowledged). When the split heals it sees the
higher epoch, steps down, truncates its unacknowledged records and follows
the new leader. The minority side is unavailable for writes during the split
— the CAP trade-off: Rail would choose consistency (no lost or forked
acknowledged data) over availability in the minority partition. Clients in
AZ-a must be able to reach the new leader to keep working. To avoid two
leaders *serving reads* during the split, the old leader should also stop
serving once its leader lease (a time-bounded promise from the quorum)
expires.

**What would change in the code:** the storage format already carries
offsets and CRCs; it would need an epoch per record (or per batch), a
"truncate to offset" operation for followers, a replication RPC, and the
publish path would wait for a quorum high-water mark instead of
`durableEnd`.
