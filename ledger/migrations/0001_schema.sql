-- Double-entry ledger. Amounts are integer cents (bigint), USD only.

CREATE TABLE accounts (
    name text PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('asset', 'liability', 'revenue'))
);

INSERT INTO accounts (name, kind) VALUES
    ('cash', 'asset'),
    ('receivable', 'asset'),
    ('fee_revenue', 'revenue');

-- One journal entry per event that moves money.
CREATE TABLE journal_entries (
    id          bigserial PRIMARY KEY,
    event_id    text NOT NULL UNIQUE,
    event_type  text NOT NULL,
    occurred_at timestamptz NOT NULL,
    -- Bank reference for entries that move cash: batch_id, payout_id, or
    -- the refund's event_id. Reconciliation matches on it.
    reference   text,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE postings (
    id           bigserial PRIMARY KEY,
    entry_id     bigint NOT NULL REFERENCES journal_entries (id),
    account      text NOT NULL REFERENCES accounts (name),
    side         text NOT NULL CHECK (side IN ('debit', 'credit')),
    amount_cents bigint NOT NULL CHECK (amount_cents > 0)
);

CREATE INDEX postings_entry_idx ON postings (entry_id);
CREATE INDEX postings_account_idx ON postings (account);

-- The dedup table: an event is applied at most once because its event_id
-- can be inserted here only once, in the same transaction as its effects.
CREATE TABLE processed_events (
    event_id     text PRIMARY KEY,
    rail_offset  bigint NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now()
);

-- Payment status only; money lives in postings.
CREATE TABLE payments (
    payment_id   text PRIMARY KEY,
    merchant_id  text NOT NULL,
    status       text NOT NULL CHECK (status IN ('authorized', 'captured', 'refunded')),
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
