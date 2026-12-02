# Rail

Rail is a small, durable, single-node message broker written in Go — a mini
Kafka / SQS. Producers publish to topics, the broker appends messages to a log
on disk, and consumer groups pull, process and ack them with at-least-once
delivery, leases, redelivery and dead-letter queues.

The repo also contains a payments ledger (`ledger/`) that consumes payment
events from Rail and records them in a double-entry ledger in PostgreSQL.

**Status: work in progress.**

All data in this repository is generated and fake.
