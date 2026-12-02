# Rail

Rail is a small, durable, single-node message broker written in Go — a mini
Kafka / SQS. Producers publish to topics, the broker appends messages to a log
on disk, and consumer groups pull, process and ack them with at-least-once
delivery, leases, redelivery and dead-letter queues.

The repo also contains a payments ledger (`ledger/`) that consumes payment
events from Rail and records them in a double-entry ledger in PostgreSQL.

**Status: work in progress.**

All data in this repository is generated and fake.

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
