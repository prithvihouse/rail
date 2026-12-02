// Package fixtures generates fake, seeded payment events and a matching
// fake bank statement. The same seed always gives the same data. Nothing
// here is real: merchants, payments, amounts and bank lines are invented.
package fixtures

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"time"
)

// Event is one payment event as published to Rail (JSON). Amounts are
// integer cents, USD only.
type Event struct {
	EventID    string    `json:"event_id"`
	Type       string    `json:"type"`
	OccurredAt time.Time `json:"occurred_at"`
	MerchantID string    `json:"merchant_id"`
	PaymentID  string    `json:"payment_id,omitempty"`
	Amount     int64     `json:"amount"`
	Fee        int64     `json:"fee,omitempty"`
	BatchID    string    `json:"batch_id,omitempty"`
	PayoutID   string    `json:"payout_id,omitempty"`
}

// Event types.
const (
	Authorized = "payment.authorized"
	Captured   = "payment.captured"
	Settlement = "settlement.received"
	Refund     = "refund.issued"
	Payout     = "payout.settled"
)

// BankLine is one line of the fake bank statement. Direction is "credit"
// (money into our bank account) or "debit" (money out).
type BankLine struct {
	Date        string
	Reference   string
	AmountCents int64
	Direction   string
}

// Config controls the size of the data and the injected statement problems.
type Config struct {
	Seed           uint64
	Merchants      int // default 5
	Days           int // default 3
	PaymentsPerDay int // default 100
	// Problems injected into the bank statement, each on a distinct line.
	MissingLines, DuplicatedLines, WrongAmounts int
}

// Injected lists the bank references that were tampered with, so tests can
// check reconciliation finds exactly these.
type Injected struct {
	Missing, Duplicated, WrongAmount []string
}

// Data is everything Generate produces.
type Data struct {
	Events   []Event
	Bank     []BankLine
	Injected Injected
}

// Generate builds the events (in time order) and the bank statement.
func Generate(cfg Config) Data {
	if cfg.Merchants <= 0 {
		cfg.Merchants = 5
	}
	if cfg.Days <= 0 {
		cfg.Days = 3
	}
	if cfg.PaymentsPerDay <= 0 {
		cfg.PaymentsPerDay = 100
	}
	g := &gen{rng: rand.New(rand.NewPCG(cfg.Seed, 0x5eed)), cfg: cfg}
	g.plan()
	events := g.walk()
	bank := bankLines(events)
	bank, inj := g.inject(bank)
	return Data{Events: events, Bank: bank, Injected: inj}
}

type gen struct {
	rng     *rand.Rand
	cfg     Config
	planned []Event
}

var day0 = time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)

func (g *gen) id(prefix string) string {
	return fmt.Sprintf("%s_%016x", prefix, g.rng.Uint64())
}

// fee is 2.9% + 30 cents, rounded to the nearest cent, in integer math.
func fee(amount int64) int64 { return (amount*29+500)/1000 + 30 }

// plan creates authorizations, captures, refund candidates, settlements and
// payouts with timestamps. Amounts that depend on running balances are
// filled in by walk.
func (g *gen) plan() {
	for d := 0; d < g.cfg.Days; d++ {
		day := day0.AddDate(0, 0, d)
		for i := 0; i < g.cfg.PaymentsPerDay; i++ {
			m := fmt.Sprintf("m_%03d", 1+g.rng.IntN(g.cfg.Merchants))
			pay := g.id("pay")
			amt := int64(500 + g.rng.IntN(49_500))
			at := day.Add(time.Duration(g.rng.IntN(20*3600)) * time.Second)
			g.add(Event{Type: Authorized, OccurredAt: at, MerchantID: m, PaymentID: pay, Amount: amt})
			if g.rng.IntN(10) == 0 {
				continue // authorization never captured (expired or voided)
			}
			capAt := at.Add(time.Duration(1+g.rng.IntN(60)) * time.Minute)
			g.add(Event{Type: Captured, OccurredAt: capAt, MerchantID: m, PaymentID: pay, Amount: amt, Fee: fee(amt)})
			if g.rng.IntN(20) == 0 {
				refund := amt
				if g.rng.IntN(2) == 0 {
					refund = amt / 2
				}
				g.add(Event{Type: Refund, OccurredAt: day.AddDate(0, 0, 1).Add(12 * time.Hour),
					MerchantID: m, PaymentID: pay, Amount: refund})
			}
		}
		next := day.AddDate(0, 0, 1)
		g.add(Event{Type: Settlement, OccurredAt: next.Add(6 * time.Hour), BatchID: "stl_" + day.Format("20060102")})
		for m := 1; m <= g.cfg.Merchants; m++ {
			mid := fmt.Sprintf("m_%03d", m)
			g.add(Event{Type: Payout, OccurredAt: next.Add(18 * time.Hour), MerchantID: mid,
				PayoutID: "po_" + mid + "_" + next.Format("20060102")})
		}
	}
	sort.SliceStable(g.planned, func(i, j int) bool { return g.planned[i].OccurredAt.Before(g.planned[j].OccurredAt) })
}

func (g *gen) add(e Event) {
	e.EventID = g.id("evt")
	g.planned = append(g.planned, e)
}

// walk replays the plan in time order, keeping the running balances that
// set settlement and payout amounts. Refunds larger than the merchant's
// current balance are dropped so the clean data never makes a merchant
// balance negative (reconciliation flags that as suspicious).
func (g *gen) walk() []Event {
	payable := map[string]int64{}
	captured := map[string]int64{} // batch id -> gross captured that day
	var out []Event
	for _, e := range g.planned {
		switch e.Type {
		case Captured:
			payable[e.MerchantID] += e.Amount - e.Fee
			captured["stl_"+e.OccurredAt.Format("20060102")] += e.Amount
		case Refund:
			if payable[e.MerchantID] < e.Amount {
				continue
			}
			payable[e.MerchantID] -= e.Amount
		case Settlement:
			e.MerchantID = "network"
			e.Amount = captured[e.BatchID]
			if e.Amount == 0 {
				continue
			}
		case Payout:
			e.Amount = payable[e.MerchantID]
			if e.Amount <= 0 {
				continue
			}
			payable[e.MerchantID] = 0
		}
		out = append(out, e)
	}
	return out
}

// bankLines lists every cash movement as the bank would report it.
func bankLines(events []Event) []BankLine {
	var out []BankLine
	for _, e := range events {
		line := BankLine{Date: e.OccurredAt.Format("2006-01-02"), AmountCents: e.Amount}
		switch e.Type {
		case Settlement:
			line.Reference, line.Direction = e.BatchID, "credit"
		case Refund:
			line.Reference, line.Direction = e.EventID, "debit"
		case Payout:
			line.Reference, line.Direction = e.PayoutID, "debit"
		default:
			continue
		}
		out = append(out, line)
	}
	return out
}

// inject tampers with distinct, randomly chosen lines.
func (g *gen) inject(lines []BankLine) ([]BankLine, Injected) {
	var inj Injected
	perm := g.rng.Perm(len(lines))
	pick := func() int {
		if len(perm) == 0 {
			return -1
		}
		i := perm[0]
		perm = perm[1:]
		return i
	}
	drop := map[int]bool{}
	for i := 0; i < g.cfg.MissingLines; i++ {
		if j := pick(); j >= 0 {
			drop[j] = true
			inj.Missing = append(inj.Missing, lines[j].Reference)
		}
	}
	var extra []BankLine
	for i := 0; i < g.cfg.DuplicatedLines; i++ {
		if j := pick(); j >= 0 {
			extra = append(extra, lines[j])
			inj.Duplicated = append(inj.Duplicated, lines[j].Reference)
		}
	}
	for i := 0; i < g.cfg.WrongAmounts; i++ {
		if j := pick(); j >= 0 {
			lines[j].AmountCents += int64(1 + g.rng.IntN(999))
			inj.WrongAmount = append(inj.WrongAmount, lines[j].Reference)
		}
	}
	var out []BankLine
	for i, l := range lines {
		if !drop[i] {
			out = append(out, l)
		}
	}
	return append(out, extra...), inj
}
