package fixtures

import (
	"bytes"
	"reflect"
	"testing"
)

func TestDeterministic(t *testing.T) {
	cfg := Config{Seed: 42, MissingLines: 1, DuplicatedLines: 1, WrongAmounts: 1}
	a, b := Generate(cfg), Generate(cfg)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed gave different data")
	}
	if c := Generate(Config{Seed: 43}); reflect.DeepEqual(a.Events, c.Events) {
		t.Fatal("different seeds gave the same events")
	}
}

func TestInvariants(t *testing.T) {
	d := Generate(Config{Seed: 7, Days: 4, PaymentsPerDay: 200})
	payable := map[string]int64{}
	seen := map[string]bool{}
	types := map[string]int{}
	for _, e := range d.Events {
		if seen[e.EventID] {
			t.Fatalf("duplicate event id %s", e.EventID)
		}
		seen[e.EventID] = true
		types[e.Type]++
		if e.Amount <= 0 || e.Fee < 0 || e.Fee > e.Amount {
			t.Fatalf("bad amounts in %+v", e)
		}
		switch e.Type {
		case Captured:
			payable[e.MerchantID] += e.Amount - e.Fee
		case Refund, Payout:
			payable[e.MerchantID] -= e.Amount
			if payable[e.MerchantID] < 0 {
				t.Fatalf("merchant %s balance negative after %s", e.MerchantID, e.EventID)
			}
		}
	}
	for _, typ := range []string{Authorized, Captured, Settlement, Refund, Payout} {
		if types[typ] == 0 {
			t.Errorf("no %s events generated", typ)
		}
	}
	if len(d.Injected.Missing)+len(d.Injected.Duplicated)+len(d.Injected.WrongAmount) != 0 {
		t.Fatal("problems injected without being asked")
	}
}

func TestInjectedProblemsAreDistinct(t *testing.T) {
	d := Generate(Config{Seed: 9, MissingLines: 2, DuplicatedLines: 2, WrongAmounts: 2})
	refs := map[string]bool{}
	for _, list := range [][]string{d.Injected.Missing, d.Injected.Duplicated, d.Injected.WrongAmount} {
		if len(list) != 2 {
			t.Fatalf("injected %v, want 2 of each", d.Injected)
		}
		for _, r := range list {
			if refs[r] {
				t.Fatalf("reference %s tampered twice", r)
			}
			refs[r] = true
		}
	}
}

func TestBankCSVRoundTrip(t *testing.T) {
	d := Generate(Config{Seed: 1})
	var buf bytes.Buffer
	if err := WriteBankCSV(&buf, d.Bank); err != nil {
		t.Fatal(err)
	}
	got, err := ReadBankCSV(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, d.Bank) {
		t.Fatal("bank CSV round trip changed the lines")
	}
	var ev bytes.Buffer
	if err := WriteEvents(&ev, d.Events); err != nil {
		t.Fatal(err)
	}
	lines, err := ReadEvents(&ev)
	if err != nil || len(lines) != len(d.Events) {
		t.Fatalf("read %d event lines, want %d (%v)", len(lines), len(d.Events), err)
	}
}
