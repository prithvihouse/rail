package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/fixtures"
)

var t0 = time.Date(2026, 1, 5, 10, 0, 0, 0, time.UTC)

func TestParseEvent(t *testing.T) {
	valid := `{"event_id":"e1","type":"payment.captured","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m_001","payment_id":"p1","amount":1000,"fee":59}`
	tests := []struct {
		name, json string
		wantErr    string
	}{
		{"valid capture", valid, ""},
		{"bad json", `{"event_id":`, "bad json"},
		{"float amount", strings.Replace(valid, `"amount":1000`, `"amount":10.5`, 1), "bad json"},
		{"unknown field", strings.Replace(valid, `"fee":59`, `"fee":59,"card":"x"`, 1), "bad json"},
		{"unknown type", strings.Replace(valid, "payment.captured", "payment.teleported", 1), "unknown type"},
		{"zero amount", strings.Replace(valid, `"amount":1000`, `"amount":0`, 1), "must be positive"},
		{"negative amount", strings.Replace(valid, `"amount":1000`, `"amount":-5`, 1), "must be positive"},
		{"fee above amount", strings.Replace(valid, `"fee":59`, `"fee":1001`, 1), "fee 1001"},
		{"negative fee", strings.Replace(valid, `"fee":59`, `"fee":-1`, 1), "fee -1"},
		{"missing event id", strings.Replace(valid, `"event_id":"e1"`, `"event_id":""`, 1), "missing event_id"},
		{"missing payment id", strings.Replace(valid, `"payment_id":"p1"`, `"payment_id":""`, 1), "missing payment_id"},
		{"settlement without batch", `{"event_id":"e2","type":"settlement.received","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"network","amount":5}`, "missing batch_id"},
		{"payout without id", `{"event_id":"e3","type":"payout.settled","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","amount":5}`, "missing payout_id"},
		{"fee on refund", `{"event_id":"e4","type":"refund.issued","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","payment_id":"p","amount":5,"fee":1}`, "fee is only allowed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseEvent([]byte(tc.json))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want malformed containing %q", err, tc.wantErr)
			}
		})
	}
}

type leg struct {
	account, side string
	amount        int64
}

func entryLegs(t *testing.T, s *Store, eventID string) []leg {
	t.Helper()
	rows, err := s.DB.Query(context.Background(), `
		SELECT p.account, p.side, p.amount_cents FROM postings p
		JOIN journal_entries je ON je.id = p.entry_id WHERE je.event_id = $1 ORDER BY p.id`, eventID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []leg
	for rows.Next() {
		var l leg
		if err := rows.Scan(&l.account, &l.side, &l.amount); err != nil {
			t.Fatal(err)
		}
		out = append(out, l)
	}
	return out
}

func TestEachEventPostsCorrectEntry(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	tests := []struct {
		ev         Event
		want       []leg
		wantStatus string
	}{
		{Event{EventID: "a1", Type: Authorized, OccurredAt: t0, MerchantID: "m1", PaymentID: "p1", Amount: 1000},
			nil, "authorized"},
		{Event{EventID: "c1", Type: Captured, OccurredAt: t0, MerchantID: "m1", PaymentID: "p1", Amount: 1000, Fee: 59},
			[]leg{{"receivable", "debit", 1000}, {"merchant_payable:m1", "credit", 941}, {"fee_revenue", "credit", 59}}, "captured"},
		{Event{EventID: "c2", Type: Captured, OccurredAt: t0, MerchantID: "m1", PaymentID: "p2", Amount: 500},
			[]leg{{"receivable", "debit", 500}, {"merchant_payable:m1", "credit", 500}}, "captured"},
		{Event{EventID: "s1", Type: Settlement, OccurredAt: t0, MerchantID: "network", BatchID: "b1", Amount: 1500},
			[]leg{{"cash", "debit", 1500}, {"receivable", "credit", 1500}}, ""},
		{Event{EventID: "r1", Type: Refund, OccurredAt: t0, MerchantID: "m1", PaymentID: "p1", Amount: 300},
			[]leg{{"merchant_payable:m1", "debit", 300}, {"cash", "credit", 300}}, "refunded"},
		{Event{EventID: "o1", Type: Payout, OccurredAt: t0, MerchantID: "m1", PayoutID: "po1", Amount: 641},
			[]leg{{"merchant_payable:m1", "debit", 641}, {"cash", "credit", 641}}, ""},
	}
	for i, tc := range tests {
		t.Run(tc.ev.Type+"/"+tc.ev.EventID, func(t *testing.T) {
			applied, err := s.Apply(ctx, tc.ev, uint64(i))
			if err != nil || !applied {
				t.Fatalf("apply: applied=%v err=%v", applied, err)
			}
			if got := entryLegs(t, s, tc.ev.EventID); !slices.Equal(got, tc.want) {
				t.Fatalf("postings = %v, want %v", got, tc.want)
			}
			if tc.want == nil && count(t, s, "SELECT count(*) FROM journal_entries WHERE event_id = $1", tc.ev.EventID) != 0 {
				t.Fatal("authorization created a journal entry")
			}
			if tc.wantStatus != "" {
				var status string
				s.DB.QueryRow(ctx, "SELECT status FROM payments WHERE payment_id = $1", tc.ev.PaymentID).Scan(&status)
				if status != tc.wantStatus {
					t.Fatalf("payment status = %q, want %q", status, tc.wantStatus)
				}
			}
		})
	}
	r, err := s.Reconcile(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Balanced() || r.TotalDebits != 1000+500+1500+300+641 {
		t.Fatalf("trial balance debits=%d credits=%d", r.TotalDebits, r.TotalCredits)
	}
}

func TestPaymentStatusNeverMovesBackwards(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	s.Apply(ctx, Event{EventID: "c", Type: Captured, OccurredAt: t0, MerchantID: "m", PaymentID: "p", Amount: 100}, 0)
	s.Apply(ctx, Event{EventID: "a", Type: Authorized, OccurredAt: t0, MerchantID: "m", PaymentID: "p", Amount: 100}, 1)
	var status string
	s.DB.QueryRow(ctx, "SELECT status FROM payments WHERE payment_id = 'p'").Scan(&status)
	if status != "captured" {
		t.Fatalf("late authorization moved status to %q", status)
	}
}

func TestDatabaseRejectsUnbalancedEntry(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	tests := []struct {
		name string
		legs []leg
	}{
		{"debits exceed credits", []leg{{"cash", "debit", 100}, {"receivable", "credit", 99}}},
		{"single leg", []leg{{"cash", "debit", 100}}},
		{"no postings", nil},
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := s.DB.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			var id int64
			if err := tx.QueryRow(ctx, `INSERT INTO journal_entries (event_id, event_type, occurred_at)
				VALUES ($1, 'test', now()) RETURNING id`, fmt.Sprint("bad", i)).Scan(&id); err != nil {
				t.Fatal(err)
			}
			for _, l := range tc.legs {
				if _, err := tx.Exec(ctx, "INSERT INTO postings (entry_id, account, side, amount_cents) VALUES ($1,$2,$3,$4)",
					id, l.account, l.side, l.amount); err != nil {
					t.Fatal(err)
				}
			}
			err = tx.Commit(ctx)
			if err == nil || !strings.Contains(err.Error(), "unbalanced") {
				t.Fatalf("commit err = %v, want unbalanced", err)
			}
		})
	}
	if _, err := s.DB.Exec(ctx, "INSERT INTO postings (entry_id, account, side, amount_cents) VALUES (1,'cash','debit',0)"); err == nil {
		t.Fatal("zero-amount posting accepted")
	}
}

func TestLedgerIsAppendOnly(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if _, err := s.Apply(ctx, Event{EventID: "s", Type: Settlement, OccurredAt: t0, MerchantID: "n", BatchID: "b", Amount: 10}, 0); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"UPDATE journal_entries SET event_type = 'x'",
		"DELETE FROM journal_entries",
		"TRUNCATE journal_entries CASCADE",
		"UPDATE postings SET amount_cents = 1",
		"DELETE FROM postings",
		"TRUNCATE postings",
	} {
		_, err := s.DB.Exec(ctx, sql)
		if err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: err = %v, want append-only rejection", sql, err)
		}
	}
	if n := count(t, s, "SELECT count(*) FROM postings"); n != 2 {
		t.Fatalf("postings = %d after rejected changes", n)
	}
}

func TestSameEventTwicePostsOnce(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	ev := Event{EventID: "dup", Type: Payout, OccurredAt: t0, MerchantID: "m", PayoutID: "po", Amount: 10}
	for i, want := range []bool{true, false, false} {
		applied, err := s.Apply(ctx, ev, uint64(i))
		if err != nil || applied != want {
			t.Fatalf("delivery %d: applied=%v err=%v, want applied=%v", i, applied, err, want)
		}
	}
	if n := count(t, s, "SELECT count(*) FROM postings"); n != 2 {
		t.Fatalf("postings = %d, want 2 (one entry)", n)
	}
}

func publishJSON(t *testing.T, c railv1.BrokerClient, payloads ...[]byte) {
	t.Helper()
	for _, p := range payloads {
		if _, err := c.Publish(context.Background(), &railv1.PublishRequest{Topic: "payments", Payload: p}); err != nil {
			t.Fatal(err)
		}
	}
}

func runConsumer(t *testing.T, s *Store, c railv1.BrokerClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cons := &Consumer{Store: s, Client: c, Topic: "payments", Group: "ledger", Lease: 5 * time.Second, Batch: 50, Logger: quiet}
	if err := cons.Run(ctx, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedTwiceThroughRailPostsOnce(t *testing.T) {
	s := testStore(t)
	c := startRail(t)
	ev, _ := json.Marshal(Event{EventID: "evt_twice", Type: Captured, OccurredAt: t0, MerchantID: "m", PaymentID: "p", Amount: 1000, Fee: 59})
	publishJSON(t, c, ev, ev) // a producer retry: same event, two offsets
	runConsumer(t, s, c)
	if n := count(t, s, "SELECT count(*) FROM journal_entries WHERE event_id = 'evt_twice'"); n != 1 {
		t.Fatalf("journal entries = %d, want 1", n)
	}
	if n := count(t, s, "SELECT count(*) FROM postings"); n != 3 {
		t.Fatalf("postings = %d, want 3", n)
	}
}

func TestMalformedEventsGoToDLQ(t *testing.T) {
	s := testStore(t)
	c := startRail(t)
	good, _ := json.Marshal(Event{EventID: "evt_good", Type: Payout, OccurredAt: t0, MerchantID: "m", PayoutID: "po", Amount: 10})
	bad := [][]byte{
		[]byte(`not json`),
		[]byte(`{"event_id":"b1","type":"payment.teleported","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","amount":5}`),
		[]byte(`{"event_id":"b2","type":"payout.settled","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","payout_id":"x","amount":0}`),
		[]byte(`{"event_id":"b3","type":"payout.settled","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","payout_id":"x","amount":-7}`),
		[]byte(`{"event_id":"b4","type":"payment.captured","occurred_at":"2026-01-05T10:00:00Z","merchant_id":"m","payment_id":"p","amount":5,"fee":6}`),
	}
	publishJSON(t, c, append(bad, good)...)
	runConsumer(t, s, c)

	resp, err := c.Read(context.Background(), &railv1.ReadRequest{Topic: "__dlq.payments~ledger", MaxMessages: 100})
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	var got []string
	for _, r := range resp.GetRecords() {
		var d railv1.DeadLetter
		if err := proto.Unmarshal(r.GetPayload(), &d); err != nil {
			t.Fatal(err)
		}
		if d.GetAttempts() != 3 {
			t.Errorf("dead letter %s after %d attempts, want 3", d.GetId(), d.GetAttempts())
		}
		got = append(got, string(d.GetPayload()))
	}
	var want []string
	for _, b := range bad {
		want = append(want, string(b))
	}
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Fatalf("dlq payloads = %q, want %q", got, want)
	}
	if n := count(t, s, "SELECT count(*) FROM processed_events"); n != 1 {
		t.Fatalf("processed_events = %d, want only the valid event", n)
	}
	if n := count(t, s, "SELECT count(*) FROM journal_entries"); n != 1 {
		t.Fatalf("journal entries = %d, want 1", n)
	}
}

func applyAll(t *testing.T, s *Store, events []fixtures.Event) {
	t.Helper()
	for i, fe := range events {
		b, _ := json.Marshal(fe)
		ev, err := ParseEvent(b)
		if err != nil {
			t.Fatalf("fixture event %d malformed: %v", i, err)
		}
		if _, err := s.Apply(context.Background(), ev, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
}

func refs[T any](items []T, ref func(T) string) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, ref(it))
	}
	sort.Strings(out)
	return out
}

func sorted(s []string) []string {
	out := slices.Clone(s)
	sort.Strings(out)
	return out
}

func TestReconcileFindsExactlyTheInjectedProblems(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			s := testStore(t)
			d := fixtures.Generate(fixtures.Config{Seed: seed, MissingLines: 2, DuplicatedLines: 1, WrongAmounts: 2})
			applyAll(t, s, d.Events)
			r, err := s.Reconcile(context.Background(), d.Bank)
			if err != nil {
				t.Fatal(err)
			}
			bankRef := func(l fixtures.BankLine) string { return l.Reference }
			if got := refs(r.MissingInBank, func(c CashItem) string { return c.Reference }); !slices.Equal(got, sorted(d.Injected.Missing)) {
				t.Errorf("missing in bank = %v, want %v", got, sorted(d.Injected.Missing))
			}
			if got := refs(r.Duplicates, bankRef); !slices.Equal(got, sorted(d.Injected.Duplicated)) {
				t.Errorf("duplicates = %v, want %v", got, sorted(d.Injected.Duplicated))
			}
			if got := refs(r.AmountMismatch, func(m Mismatch) string { return m.Reference }); !slices.Equal(got, sorted(d.Injected.WrongAmount)) {
				t.Errorf("amount mismatches = %v, want %v", got, sorted(d.Injected.WrongAmount))
			}
			if len(r.MissingInLedger) != 0 || len(r.NegativeMerchants) != 0 || !r.Balanced() {
				t.Errorf("unexpected findings: missing in ledger %v, negative %v, balanced %v",
					r.MissingInLedger, r.NegativeMerchants, r.Balanced())
			}
			cash := count(t, s, "SELECT count(*) FROM postings WHERE account = 'cash'")
			if want := cash - len(d.Injected.Missing) - len(d.Injected.WrongAmount); r.Matched != want {
				t.Errorf("matched = %d, want %d", r.Matched, want)
			}
		})
	}
}

func TestReconcileFlagsLedgerGapsAndNegativeBalances(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	s.Apply(ctx, Event{EventID: "c", Type: Captured, OccurredAt: t0, MerchantID: "m", PaymentID: "p", Amount: 100}, 0)
	s.Apply(ctx, Event{EventID: "o", Type: Payout, OccurredAt: t0, MerchantID: "m", PayoutID: "po_1", Amount: 150}, 1)
	bank := []fixtures.BankLine{
		{Date: "2026-01-05", Reference: "po_1", AmountCents: 150, Direction: "debit"},
		{Date: "2026-01-05", Reference: "stl_unknown", AmountCents: 999, Direction: "credit"},
	}
	r, err := s.Reconcile(ctx, bank)
	if err != nil {
		t.Fatal(err)
	}
	if r.Matched != 1 || len(r.MissingInLedger) != 1 || r.MissingInLedger[0].Reference != "stl_unknown" {
		t.Fatalf("report = %+v", r)
	}
	if len(r.NegativeMerchants) != 1 || r.NegativeMerchants[0].Account != "merchant_payable:m" {
		t.Fatalf("negative merchants = %+v", r.NegativeMerchants)
	}
}
