# Rail

Rail is a small, durable, **single-node** message broker written in Go: a
mini version of Kafka or AWS SQS.

Producers publish messages to a topic. Rail writes each message to an
append-only log on disk and only says "saved" after the disk confirms it.
Consumer groups pull messages, process them and ack them. If a consumer
doesn't ack in time, the message is delivered again; if it keeps failing, it
moves to a dead-letter queue. Delivery is **at-least-once**.

The name has two meanings: a kitchen ticket rail (the ticket stays on the rail
until the dish is out) and *payment rails*, the systems that move money. The
repo also contains a **payments ledger** (`ledger/`) that consumes payment
events from Rail and records them in a double-entry ledger in PostgreSQL, with
exactly-once *effects* on top of at-least-once delivery.

All data in this repository is generated and fake: no real money, cards,
names or bank details.

## Architecture

```mermaid
flowchart LR
    P[producers] -->|Publish| S
    C[consumer groups] -->|Consume / Ack / Nack| S
    subgraph raild["raild (one process, one machine)"]
      S["gRPC server<br/>validation, limits"] --> B["broker<br/>topics, groups, leases,<br/>receipt handles, DLQ"]
      B --> L["storage<br/>append-only log per topic<br/>group commit (fsync)"]
      B --> K["checkpoint worker"]
      B -.-> M["/metrics (Prometheus)"]
    end
    L --> D[("data/&lt;topic&gt;/log")]
    K --> G[("data/&lt;topic&gt;/groups/&lt;group&gt;.offset")]
    B -->|after max attempts| Q["__dlq.&lt;topic&gt;~&lt;group&gt;"]
    LC["ledger consumer"] -->|Consume / Ack| S
    LC --> PG[("PostgreSQL<br/>double-entry ledger")]
```

- **Storage** (`internal/storage`): one log file per topic; records carry an
  offset, timestamp, length and CRC-32C. Two high-water marks — `appendedEnd`
  (written) and `durableEnd` (fsynced) — decide what publishers are told and
  what readers can see. Group commit lets many publishers share one fsync.
- **Broker** (`internal/broker`): topics, consumer groups with leases and
  random receipt handles, out-of-order acks, periodic checkpoints,
  dead-letter queues and resource limits.
- **Server** (`internal/server`): gRPC API `rail.v1.Broker` (Publish, Read,
  Consume, Ack, Nack, Stats) and Prometheus metrics.

Details: [docs/DESIGN.md](docs/DESIGN.md).

## Guarantees and failure model

- Under `fsync=always` and `fsync=batch`, a successful Publish response means
  the record was synced to disk (fsync returned success).
- Rail recovers every acknowledged publish after a **broker process crash**.
  After an OS crash or power loss, this holds only if the filesystem and disk
  honor fsync.
- Not guaranteed: disk loss, media corruption, loss of the host.
  `fsync=never` has no durability guarantee for anything, including DLQ
  records.
- A Publish that times out or errors **may still have been saved**. Producer
  retries can create duplicates; this is normal for at-least-once.
- At most one **valid lease** exists per message within a consumer group at
  any time. A consumer whose lease expired may still be processing, so
  duplicate processing is possible.
- Consumer checkpoints are saved periodically. After a crash, recently acked
  messages may be redelivered.
- Process-crash (SIGKILL) tests do **not** prove power-loss durability: a
  killed process leaves the OS page cache intact.
- Rail is single-node. It is not a distributed or replicated broker.
- Rail itself does not deliver exactly once. The ledger achieves
  exactly-once *effects* through idempotent processing.
- Supported platforms: Linux and macOS. Windows is not supported.

Rail has **no authentication or TLS**. It binds to `127.0.0.1` by default;
never expose it to the internet.

## How to run

Requirements: Go (the version pinned in `go.mod`), and Docker for Postgres,
Redis and the compose stack.

```sh
make build test                      # build bin/*, go vet, go test -race
bin/raild -data ./data -fsync batch  # broker on 127.0.0.1:7070, metrics on :9100

bin/rail publish -topic orders "hello"
bin/rail read -topic orders
bin/rail consume -topic orders -group billing -lease 30s   # prints receipt handles
bin/rail ack -topic orders -group billing <handle>
bin/rail stats
```

Useful `raild` flags: `-fsync always|batch|never`, `-batch-interval 5ms`,
`-batch-size 256`, `-max-attempts 3`, `-checkpoint-interval 100ms`,
`-shutdown-timeout 10s`, `-repair` (truncate at the first bad record; may lose
acknowledged data). `bin/raild -h` lists every limit.

Other targets:

| Command | What it does |
|---|---|
| `make up` / `make down` | Docker compose: Postgres, Redis, the broker and Prometheus (all on 127.0.0.1) |
| `make fuzz` | storage fuzz tests, 30 s each |
| `make crashtest ITER=1000 SEED=1` | broker crash-test harness (process-crash trials) |
| `make ledger-test` | ledger tests against the compose Postgres |
| `make ledger-crashtest ITER=200 SEED=1` | kills the ledger consumer repeatedly, then checks exactly-once effects |
| `make reconcile SEED=42` | generate events and a bank CSV, run them through Rail and the ledger, print the reconciliation report |
| `make bench` | the standard benchmark set (about two hours) |

## Results

Measured on macOS 27.2.1, Apple M2 (8 cores), 8 GiB RAM, APFS on the internal
SSD, Go 1.27.4. On macOS, fsync is `F_FULLFSYNC` (about 3 ms here), so these
numbers don't carry over to Linux. Full tables, methods and caveats:
[docs/RESULTS.md](docs/RESULTS.md).

**Crash tests (process-crash trials).** SIGKILL at random moments, or a
failpoint that exits at the worst moment (after write before fsync, after
fsync before the response, before a checkpoint rename, after a DLQ write
before the source is marked done), then restart and verify.

| fsync | trials | acknowledged publishes checked | violations |
|---|---|---|---|
| always | 1000 | 129,461 | 0 |
| batch | 1000 | 232,275 | 0 |
| never | 1000 | 20,281,322 | 0 (no guarantee; the page cache survives a process kill) |

These do **not** prove power-loss durability: a killed process leaves the OS
page cache intact.

**Throughput and latency** (closed loop, 1 KiB payloads, 4 consumers, median
of 5 × 30 s runs, Rail native):

| fsync | producers | publish msgs/s | publish p50 | publish p99 | e2e p99 |
|---|---|---|---|---|---|
| always | 1 | 312 | 3.02 ms | 8.02 ms | 9.40 ms |
| always | 64 | 9,426 | 6.63 ms | 13.91 ms | 16.55 ms |
| batch (5 ms) | 64 | 6,781 | 8.20 ms | 27.57 ms | 30.58 ms |
| never (unsafe) | 64 | 65,687 | 1.02 ms | 3.99 ms | 5.92 ms |

Group commit is what makes durability affordable: 64 concurrent publishers
share fsyncs and get 30× the throughput of one at about twice the latency.
The profiling pass found that `always` was re-fsyncing for every queued
publisher; fixing it took 64-producer throughput from 653 to 8,922 msgs/s
([BUGS.md B7](docs/BUGS.md)).

**Recovery:** opening a 1M-record (145 MiB) log takes 46 ms with a warm page
cache; the index costs ~8.5 bytes per record (8 MiB per million).

## Payments ledger

`ledger/` is a separate Go module: a consumer that reads fake payment events
from Rail and records them in a **double-entry ledger** in PostgreSQL, then
**reconciles** the ledger against a fake bank statement.

- **Events** (`payment.authorized`, `payment.captured`, `settlement.received`,
  `refund.issued`, `payout.settled`) carry amounts as integer cents (USD).
  An authorization is a hold, so it only updates the payment's status; every
  other event posts a balanced journal entry.
- **Exactly-once effects on top of at-least-once delivery.** For each message
  the consumer runs one transaction: insert the `event_id` into
  `processed_events ... ON CONFLICT DO NOTHING`; if that inserted nothing,
  the event is a duplicate and is skipped; otherwise write the journal entry,
  postings and payment status. It **commits, then acks**. A crash between the
  two makes Rail redeliver, and the dedup row turns the replay into a no-op.
  Rail itself does not deliver exactly once.
- **The database enforces the books**: a deferred constraint trigger rejects
  any journal entry whose debits don't equal its credits, and triggers block
  UPDATE/DELETE on journal entries and postings (mistakes are fixed with
  reversing entries).
- **Malformed events** (bad JSON, unknown type, non-positive amount, fee
  greater than amount) are never acked, so Rail moves them to its DLQ
  (`__dlq.payments~ledger`) after 3 attempts.
- **Reconciliation** matches every `cash` posting to a bank line by reference
  (`batch_id`, `payout_id`, or the refund's `event_id`) and amount, and reports
  matched lines, lines missing on either side, amount mismatches, duplicated
  bank lines, the trial balance and any negative merchant balance.

Results (see `docs/RESULTS.md` for the environment):

- **Ledger crash test** (`make ledger-crashtest ITER=200 SEED=20261202`):
  200 process kills of the consumer (96 at the `after_commit_before_ack`
  failpoint, 104 by SIGKILL at random moments) while 619 events flowed (591
  unique, 28 published twice). Afterwards all 591 events were processed exactly
  once, the 291 journal entries matched the generated events, and the trial
  balance was zero (debits = credits = 20,968,610 cents). These are
  process-crash trials.
- **Reconciliation** (`make reconcile SEED=42`): 604 events, 29 bank lines with
  one missing line, one duplicated line and one wrong amount injected. The
  report found exactly those three problems, 27 matched lines, and a balanced
  trial balance.

```
make up                       # Postgres (and Redis) on 127.0.0.1
make ledger-test              # ledger tests against the compose Postgres
make reconcile SEED=42        # generate, run through Rail, reconcile
make ledger-crashtest ITER=200 SEED=1
```

## Docker

```sh
make up      # Postgres, Redis, the broker (fsync=batch) and Prometheus
bin/rail -addr 127.0.0.1:7070 publish -topic demo hello
open http://127.0.0.1:9090   # Prometheus; try rate(rail_published_total[1m])
make down
```

Every port is published on `127.0.0.1` only. Inside its container the broker
listens on `0.0.0.0` so Docker can forward to it. On macOS, Docker runs in a
VM, and fsync inside it goes to the VM's virtual disk; the durability claims
above are for native runs.

## Repository layout

```
cmd/raild/          broker server            cmd/rail/       CLI
cmd/crashtest/      crash-test harness       cmd/bench/      load generator
internal/storage/   append-only log, recovery, group commit
internal/broker/    topics, consumer groups, leases, checkpoints, DLQ, limits
internal/server/    gRPC handlers           internal/metrics/  Prometheus
internal/failpoint/ crash points (only with -tags failpoints)
api/proto, api/gen  gRPC API and generated code
fixtures/           seeded fake payment events and bank statements
ledger/             payments ledger (separate Go module)
deploy/             Dockerfile, docker-compose.yml, prometheus.yml, redis.conf
docs/               DESIGN, DECISIONS, BUGS, RESULTS
```

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md): file format, high-water marks, recovery,
  group commit and lock ordering, consumer groups, checkpoints, DLQ, limits,
  the ledger, and how replication would work (not built).
- [docs/RESULTS.md](docs/RESULTS.md): every measured number, with the
  environment it came from.
- [docs/DECISIONS.md](docs/DECISIONS.md): design choices and trade-offs.
- [docs/BUGS.md](docs/BUGS.md): real bugs found while building, with
  regression tests.

## License

MIT. All data in this repository is generated and fake.
