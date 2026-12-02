package ledger

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/prithvihouse/rail/fixtures"
)

// CashItem is one cash posting in the ledger, as the bank would see it.
type CashItem struct {
	Reference   string
	EventID     string
	AmountCents int64
	Direction   string // "credit" = money in (cash debited), "debit" = money out
}

// Mismatch is a reference present on both sides with different amounts or
// directions.
type Mismatch struct {
	Reference    string
	Ledger, Bank int64
	LedgerDir    string
	BankDir      string
}

// AccountBalance is one row of the trial balance.
type AccountBalance struct {
	Account         string
	Kind            string
	Debits, Credits int64
}

// Report is the result of reconciling the ledger's cash account with a
// bank statement.
type Report struct {
	Matched           int
	MissingInLedger   []fixtures.BankLine // on the statement, not in our books
	MissingInBank     []CashItem          // in our books, not on the statement
	AmountMismatch    []Mismatch
	Duplicates        []fixtures.BankLine // extra statement lines for a reference already seen
	TrialBalance      []AccountBalance
	TotalDebits       int64
	TotalCredits      int64
	NegativeMerchants []AccountBalance
}

// Reconcile matches every cash posting to a bank line by reference and
// amount and computes the trial balance.
func (s *Store) Reconcile(ctx context.Context, bank []fixtures.BankLine) (Report, error) {
	var r Report
	items, err := s.cashItems(ctx)
	if err != nil {
		return r, err
	}
	byRef := map[string]fixtures.BankLine{}
	for _, l := range bank {
		if _, dup := byRef[l.Reference]; dup {
			r.Duplicates = append(r.Duplicates, l)
			continue
		}
		byRef[l.Reference] = l
	}
	inLedger := map[string]bool{}
	for _, it := range items {
		inLedger[it.Reference] = true
		l, ok := byRef[it.Reference]
		switch {
		case !ok:
			r.MissingInBank = append(r.MissingInBank, it)
		case l.AmountCents != it.AmountCents || l.Direction != it.Direction:
			r.AmountMismatch = append(r.AmountMismatch, Mismatch{
				Reference: it.Reference, Ledger: it.AmountCents, Bank: l.AmountCents,
				LedgerDir: it.Direction, BankDir: l.Direction,
			})
		default:
			r.Matched++
		}
	}
	for _, l := range bank {
		if !inLedger[l.Reference] {
			r.MissingInLedger = append(r.MissingInLedger, l)
		}
	}
	if err := s.trialBalance(ctx, &r); err != nil {
		return r, err
	}
	return r, nil
}

func (s *Store) cashItems(ctx context.Context) ([]CashItem, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT coalesce(je.reference, ''), je.event_id, p.side, p.amount_cents
		FROM postings p JOIN journal_entries je ON je.id = p.entry_id
		WHERE p.account = 'cash' ORDER BY je.id`)
	if err != nil {
		return nil, fmt.Errorf("query cash postings: %w", err)
	}
	defer rows.Close()
	var out []CashItem
	for rows.Next() {
		var it CashItem
		var side string
		if err := rows.Scan(&it.Reference, &it.EventID, &side, &it.AmountCents); err != nil {
			return nil, err
		}
		it.Direction = "debit" // a credit to cash is money leaving the bank account
		if side == "debit" {
			it.Direction = "credit"
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) trialBalance(ctx context.Context, r *Report) error {
	rows, err := s.DB.Query(ctx, `
		SELECT a.name, a.kind,
		       coalesce(sum(p.amount_cents) FILTER (WHERE p.side = 'debit'), 0),
		       coalesce(sum(p.amount_cents) FILTER (WHERE p.side = 'credit'), 0)
		FROM accounts a LEFT JOIN postings p ON p.account = a.name
		GROUP BY a.name, a.kind ORDER BY a.name`)
	if err != nil {
		return fmt.Errorf("query trial balance: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var b AccountBalance
		if err := rows.Scan(&b.Account, &b.Kind, &b.Debits, &b.Credits); err != nil {
			return err
		}
		r.TrialBalance = append(r.TrialBalance, b)
		r.TotalDebits += b.Debits
		r.TotalCredits += b.Credits
		if strings.HasPrefix(b.Account, "merchant_payable:") && b.Credits-b.Debits < 0 {
			r.NegativeMerchants = append(r.NegativeMerchants, b)
		}
	}
	return rows.Err()
}

// Balanced reports whether total debits equal total credits.
func (r Report) Balanced() bool { return r.TotalDebits == r.TotalCredits }

// Print writes a human-readable report.
func (r Report) Print(w io.Writer) {
	fmt.Fprintf(w, "Reconciliation report\n=====================\n")
	fmt.Fprintf(w, "matched:            %d\n", r.Matched)
	fmt.Fprintf(w, "missing in ledger:  %d\n", len(r.MissingInLedger))
	for _, l := range r.MissingInLedger {
		fmt.Fprintf(w, "  - %s %s %s %s\n", l.Date, l.Reference, cents(l.AmountCents), l.Direction)
	}
	fmt.Fprintf(w, "missing in bank:    %d\n", len(r.MissingInBank))
	for _, it := range r.MissingInBank {
		fmt.Fprintf(w, "  - %s %s %s (event %s)\n", it.Reference, cents(it.AmountCents), it.Direction, it.EventID)
	}
	fmt.Fprintf(w, "amount mismatch:    %d\n", len(r.AmountMismatch))
	for _, m := range r.AmountMismatch {
		fmt.Fprintf(w, "  - %s ledger %s %s, bank %s %s\n", m.Reference, cents(m.Ledger), m.LedgerDir, cents(m.Bank), m.BankDir)
	}
	fmt.Fprintf(w, "duplicates in bank: %d\n", len(r.Duplicates))
	for _, l := range r.Duplicates {
		fmt.Fprintf(w, "  - %s %s %s %s\n", l.Date, l.Reference, cents(l.AmountCents), l.Direction)
	}
	fmt.Fprintf(w, "\nTrial balance\n")
	sort.Slice(r.TrialBalance, func(i, j int) bool { return r.TrialBalance[i].Account < r.TrialBalance[j].Account })
	for _, b := range r.TrialBalance {
		fmt.Fprintf(w, "  %-28s %-9s debits %14s credits %14s\n", b.Account, b.Kind, cents(b.Debits), cents(b.Credits))
	}
	fmt.Fprintf(w, "  %-38s debits %14s credits %14s  balanced=%t\n", "TOTAL", cents(r.TotalDebits), cents(r.TotalCredits), r.Balanced())
	fmt.Fprintf(w, "negative merchant balances: %d\n", len(r.NegativeMerchants))
	for _, b := range r.NegativeMerchants {
		fmt.Fprintf(w, "  - %s balance %s\n", b.Account, cents(b.Credits-b.Debits))
	}
}

// cents formats integer cents as dollars without ever using floats.
func cents(c int64) string {
	sign := ""
	if c < 0 {
		sign, c = "-", -c
	}
	return fmt.Sprintf("%s$%d.%02d", sign, c/100, c%100)
}
