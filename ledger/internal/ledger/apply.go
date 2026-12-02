package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// errDuplicate is returned inside Apply's transaction for a replayed event.
var errDuplicate = errors.New("duplicate event")

// Apply records ev in ONE transaction: the dedup row in processed_events,
// the journal entry with its postings, and the payment status. It returns
// applied=false if the event was already processed (a redelivery or a
// duplicate publish), in which case nothing changes.
//
// Because the dedup insert and the effects commit or roll back together,
// an event's effects happen exactly once no matter how often Rail delivers
// it.
func (s *Store) Apply(ctx context.Context, ev Event, railOffset uint64) (applied bool, err error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit

	err = applyTx(ctx, tx, ev, railOffset)
	if errors.Is(err, errDuplicate) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("apply %s: %w", ev.EventID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit %s: %w", ev.EventID, err)
	}
	return true, nil
}

func applyTx(ctx context.Context, tx pgx.Tx, ev Event, railOffset uint64) error {
	tag, err := tx.Exec(ctx,
		"INSERT INTO processed_events (event_id, rail_offset) VALUES ($1, $2) ON CONFLICT DO NOTHING",
		ev.EventID, int64(railOffset))
	if err != nil {
		return fmt.Errorf("dedup insert: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return errDuplicate
	}
	if ref, legs := ev.entry(); len(legs) > 0 {
		if err := insertEntry(ctx, tx, ev, ref, legs); err != nil {
			return err
		}
	}
	return updatePayment(ctx, tx, ev)
}

func insertEntry(ctx context.Context, tx pgx.Tx, ev Event, ref string, legs []posting) error {
	var refArg any
	if ref != "" {
		refArg = ref
	}
	var id int64
	err := tx.QueryRow(ctx,
		`INSERT INTO journal_entries (event_id, event_type, occurred_at, reference)
		 VALUES ($1, $2, $3, $4) RETURNING id`,
		ev.EventID, ev.Type, ev.OccurredAt, refArg).Scan(&id)
	if err != nil {
		return fmt.Errorf("insert entry: %w", err)
	}
	for _, p := range legs {
		if p.amount == 0 {
			continue // e.g. a fee of 0: postings must be positive
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO accounts (name, kind) VALUES ($1, 'liability') ON CONFLICT DO NOTHING", p.account); err != nil {
			return fmt.Errorf("ensure account: %w", err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO postings (entry_id, account, side, amount_cents) VALUES ($1, $2, $3, $4)",
			id, p.account, p.side, p.amount); err != nil {
			return fmt.Errorf("insert posting: %w", err)
		}
	}
	return nil
}

// updatePayment moves a payment's status forward only
// (authorized < captured < refunded), so events arriving out of order
// can't move it backwards.
func updatePayment(ctx context.Context, tx pgx.Tx, ev Event) error {
	status := map[string]string{Authorized: "authorized", Captured: "captured", Refund: "refunded"}[ev.Type]
	if status == "" {
		return nil
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO payments (payment_id, merchant_id, status, amount_cents) VALUES ($1, $2, $3, $4)
		ON CONFLICT (payment_id) DO UPDATE SET
			status = CASE
				WHEN array_position(ARRAY['authorized','captured','refunded'], EXCLUDED.status)
				   > array_position(ARRAY['authorized','captured','refunded'], payments.status)
				THEN EXCLUDED.status ELSE payments.status END,
			updated_at = now()`,
		ev.PaymentID, ev.MerchantID, status, ev.Amount)
	if err != nil {
		return fmt.Errorf("update payment: %w", err)
	}
	return nil
}
