package fixtures

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
)

// WriteEvents writes one JSON event per line.
func WriteEvents(w io.Writer, events []Event) error {
	enc := json.NewEncoder(w)
	for _, e := range events {
		if err := enc.Encode(e); err != nil {
			return fmt.Errorf("encode event: %w", err)
		}
	}
	return nil
}

// ReadEvents reads JSON lines written by WriteEvents, returning each line's
// raw bytes so they can be published exactly as generated.
func ReadEvents(r io.Reader) ([][]byte, error) {
	var out [][]byte
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		out = append(out, append([]byte(nil), sc.Bytes()...))
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read events: %w", err)
	}
	return out, nil
}

var bankHeader = []string{"date", "reference", "amount_cents", "direction"}

// WriteBankCSV writes the statement with a header row.
func WriteBankCSV(w io.Writer, lines []BankLine) error {
	cw := csv.NewWriter(w)
	cw.Write(bankHeader)
	for _, l := range lines {
		cw.Write([]string{l.Date, l.Reference, strconv.FormatInt(l.AmountCents, 10), l.Direction})
	}
	cw.Flush()
	return cw.Error()
}

// ReadBankCSV parses a statement written by WriteBankCSV.
func ReadBankCSV(r io.Reader) ([]BankLine, error) {
	rows, err := csv.NewReader(r).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read bank csv: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("bank csv is empty")
	}
	var out []BankLine
	for i, row := range rows[1:] {
		if len(row) != 4 {
			return nil, fmt.Errorf("bank csv line %d: want 4 fields, got %d", i+2, len(row))
		}
		amt, err := strconv.ParseInt(row[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bank csv line %d: amount: %w", i+2, err)
		}
		if row[3] != "credit" && row[3] != "debit" {
			return nil, fmt.Errorf("bank csv line %d: direction %q", i+2, row[3])
		}
		out = append(out, BankLine{Date: row[0], Reference: row[1], AmountCents: amt, Direction: row[3]})
	}
	return out, nil
}
