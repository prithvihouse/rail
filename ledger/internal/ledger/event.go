// Package ledger records payment events from Rail in a double-entry
// ledger in PostgreSQL, with exactly-once effects on top of Rail's
// at-least-once delivery.
package ledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event types.
const (
	Authorized = "payment.authorized"
	Captured   = "payment.captured"
	Settlement = "settlement.received"
	Refund     = "refund.issued"
	Payout     = "payout.settled"
)

// Event is a payment event. Amounts are integer cents: JSON numbers with a
// fraction (12.5) fail to decode into int64, so a float never reaches the
// ledger.
type Event struct {
	EventID    string    `json:"event_id"`
	Type       string    `json:"type"`
	OccurredAt time.Time `json:"occurred_at"`
	MerchantID string    `json:"merchant_id"`
	PaymentID  string    `json:"payment_id"`
	Amount     int64     `json:"amount"`
	Fee        int64     `json:"fee"`
	BatchID    string    `json:"batch_id"`
	PayoutID   string    `json:"payout_id"`
}

// ErrMalformed marks events that can never be applied. They are never
// acked, so Rail dead-letters them after max attempts.
var ErrMalformed = errors.New("malformed event")

// ParseEvent decodes and validates one event.
func ParseEvent(b []byte) (Event, error) {
	var e Event
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return Event{}, fmt.Errorf("%w: bad json: %v", ErrMalformed, err)
	}
	if err := e.validate(); err != nil {
		return Event{}, fmt.Errorf("%w: event %q: %v", ErrMalformed, e.EventID, err)
	}
	return e, nil
}

func (e Event) validate() error {
	switch e.Type {
	case Authorized, Captured, Refund, Settlement, Payout:
	default:
		return fmt.Errorf("unknown type %q", e.Type)
	}
	switch {
	case e.EventID == "":
		return errors.New("missing event_id")
	case e.MerchantID == "":
		return errors.New("missing merchant_id")
	case e.OccurredAt.IsZero():
		return errors.New("missing occurred_at")
	case e.Amount <= 0:
		return fmt.Errorf("amount %d must be positive", e.Amount)
	case e.Fee < 0 || e.Fee > e.Amount:
		return fmt.Errorf("fee %d must be between 0 and amount %d", e.Fee, e.Amount)
	case e.Fee != 0 && e.Type != Captured:
		return fmt.Errorf("fee is only allowed on %s", Captured)
	}
	switch e.Type {
	case Authorized, Captured, Refund:
		if e.PaymentID == "" {
			return errors.New("missing payment_id")
		}
	case Settlement:
		if e.BatchID == "" {
			return errors.New("missing batch_id")
		}
	case Payout:
		if e.PayoutID == "" {
			return errors.New("missing payout_id")
		}
	}
	return nil
}

// posting is one leg of a journal entry.
type posting struct {
	account string
	side    string // "debit" or "credit"
	amount  int64
}

// entry returns the journal entry for e: its bank reference and postings.
// Authorizations return no postings: a hold moves no money.
func (e Event) entry() (reference string, legs []posting) {
	merchant := "merchant_payable:" + e.MerchantID
	switch e.Type {
	case Captured:
		return "", []posting{
			{"receivable", "debit", e.Amount},
			{merchant, "credit", e.Amount - e.Fee},
			{"fee_revenue", "credit", e.Fee},
		}
	case Settlement:
		return e.BatchID, []posting{{"cash", "debit", e.Amount}, {"receivable", "credit", e.Amount}}
	case Refund:
		return e.EventID, []posting{{merchant, "debit", e.Amount}, {"cash", "credit", e.Amount}}
	case Payout:
		return e.PayoutID, []posting{{merchant, "debit", e.Amount}, {"cash", "credit", e.Amount}}
	}
	return "", nil
}
