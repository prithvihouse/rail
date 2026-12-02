package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"strings"
	"testing"
)

// buildLog writes a log file in dir containing payloads and returns the file
// position of each record.
func buildLog(t *testing.T, dir string, payloads ...[]byte) []int64 {
	t.Helper()
	l := mustOpen(t, dir, Options{Policy: Never})
	for _, p := range payloads {
		if _, err := l.Append(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	l.mu.Lock()
	pos := append([]int64(nil), l.index...)
	l.mu.Unlock()
	mustClose(t, l)
	return pos
}

func editFile(t *testing.T, path string, edit func([]byte) []byte) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, edit(b), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryTable(t *testing.T) {
	small := []byte("small payload")
	big := bytes.Repeat([]byte("B"), MaxPayload)
	tests := []struct {
		name            string
		payloads        [][]byte
		edit            func(b []byte, pos []int64) []byte
		repair          bool
		wantErr         string // substring; empty means Open succeeds
		wantRecords     int
		wantTruncations int64
	}{
		{
			name:        "clean log",
			payloads:    [][]byte{small, small},
			edit:        func(b []byte, _ []int64) []byte { return b },
			wantRecords: 2,
		},
		{
			name:    "wrong magic",
			edit:    func(b []byte, _ []int64) []byte { b[0] = 'X'; return b },
			wantErr: "magic",
		},
		{
			name:    "missing header (empty file)",
			edit:    func(b []byte, _ []int64) []byte { return b[:0] },
			wantErr: "magic",
		},
		{
			name:    "unsupported version",
			edit:    func(b []byte, _ []int64) []byte { binary.BigEndian.PutUint16(b[8:], 2); return b },
			wantErr: "unsupported format version 2",
		},
		{
			name:     "offset out of sequence",
			payloads: [][]byte{small},
			edit: func(b []byte, _ []int64) []byte {
				return appendRecord(b, 5, 1, small) // valid CRC, wrong offset
			},
			wantErr: "offset out of sequence",
		},
		{
			name:        "torn write: cut inside last header",
			payloads:    [][]byte{small, small, small},
			edit:        func(b []byte, pos []int64) []byte { return b[:pos[2]+10] },
			wantRecords: 2, wantTruncations: 1,
		},
		{
			name:        "torn write: cut inside last payload",
			payloads:    [][]byte{small, small, small},
			edit:        func(b []byte, pos []int64) []byte { return b[:len(b)-3] },
			wantRecords: 2, wantTruncations: 1,
		},
		{
			name:        "torn write: last record bad crc",
			payloads:    [][]byte{small, small, small},
			edit:        func(b []byte, _ []int64) []byte { b[len(b)-1] ^= 0xff; return b },
			wantRecords: 2, wantTruncations: 1,
		},
		{
			name:     "torn write: impossible length",
			payloads: [][]byte{small, small},
			edit: func(b []byte, pos []int64) []byte {
				binary.BigEndian.PutUint32(b[pos[1]+16:], 0xffffffff)
				return b
			},
			wantRecords: 1, wantTruncations: 1,
		},
		{
			name:        "torn write: garbage tail after valid records",
			payloads:    [][]byte{small},
			edit:        func(b []byte, _ []int64) []byte { return append(b, bytes.Repeat([]byte{0xAB}, 1000)...) },
			wantRecords: 1, wantTruncations: 1,
		},
		{
			name:        "torn write: max-size record cut short",
			payloads:    [][]byte{small, big},
			edit:        func(b []byte, _ []int64) []byte { return b[:len(b)-1] },
			wantRecords: 1, wantTruncations: 1,
		},
		{
			name:     "corruption in the middle fails",
			payloads: [][]byte{small, small, big, big},
			edit:     func(b []byte, pos []int64) []byte { b[pos[1]+recordHeaderSize] ^= 0xff; return b },
			wantErr:  "refusing to start",
		},
		{
			name:        "corruption in the middle with -repair truncates",
			payloads:    [][]byte{small, small, big, big},
			edit:        func(b []byte, pos []int64) []byte { b[pos[1]+recordHeaderSize] ^= 0xff; return b },
			repair:      true,
			wantRecords: 1, wantTruncations: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pos := buildLog(t, dir, tc.payloads...)
			editFile(t, logPath(dir), func(b []byte) []byte { return tc.edit(b, pos) })

			hooks := &countingHooks{}
			l, err := Open(dir, Options{Policy: Always, Repair: tc.repair, Hooks: hooks, Logger: quietLogger})
			if tc.wantErr != "" {
				if err == nil {
					l.Close(t.Context())
					t.Fatalf("Open succeeded, want error containing %q", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer mustClose(t, l)
			if got := len(readAll(t, l)); got != tc.wantRecords {
				t.Fatalf("recovered %d records, want %d", got, tc.wantRecords)
			}
			if got := hooks.truncations.Load(); got != tc.wantTruncations {
				t.Fatalf("truncations = %d, want %d", got, tc.wantTruncations)
			}
			// Appends continue right after the recovered records.
			if off := mustAppend(t, l, "next"); off != uint64(tc.wantRecords) {
				t.Fatalf("next offset = %d, want %d", off, tc.wantRecords)
			}
			if got := len(readAll(t, l)); got != tc.wantRecords+1 {
				t.Fatalf("after append read %d records", got)
			}
		})
	}
}

// TestTruncationIsPersistent checks the truncated tail is gone from the
// file itself, so a second restart sees a clean log.
func TestTruncationIsPersistent(t *testing.T) {
	dir := t.TempDir()
	pos := buildLog(t, dir, []byte("a"), []byte("b"))
	editFile(t, logPath(dir), func(b []byte) []byte { return b[:len(b)-1] })
	l := mustOpen(t, dir, Options{Policy: Always})
	mustClose(t, l)
	fi, err := os.Stat(logPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != pos[1] {
		t.Fatalf("file size = %d, want %d (truncated at the torn record)", fi.Size(), pos[1])
	}
}

// TestRecoveredRecordsSyncedBeforeDurable: after a process crash, records
// may be only in the page cache. Open must fsync them before they count as
// durable; if that fsync fails, Open must fail rather than serve them.
func TestRecoveredRecordsSyncedBeforeDurable(t *testing.T) {
	t.Run("synced on open", func(t *testing.T) {
		dir := t.TempDir()
		buildLog(t, dir, []byte("a"), []byte("b")) // written with Never: never synced
		l, ff, _ := openFault(t, dir, Options{Policy: Always})
		if ff.syncs.Load() < 1 {
			t.Fatal("Open marked recovered records durable without fsync")
		}
		if l.DurableEnd() != 2 {
			t.Fatalf("durableEnd = %d, want 2", l.DurableEnd())
		}
	})
	t.Run("sync failure fails open", func(t *testing.T) {
		dir := t.TempDir()
		buildLog(t, dir, []byte("a"))
		_, err := Open(dir, Options{
			Policy: Batch, Logger: quietLogger,
			OpenFile: func(path string) (File, error) {
				f, err := OpenOSFile(path)
				if err != nil {
					return nil, err
				}
				ff := &faultFile{File: f.(*os.File)}
				ff.setSync(func() error { return errors.New("injected EIO") })
				return ff, nil
			},
		})
		if err == nil || !strings.Contains(err.Error(), "sync recovered log") {
			t.Fatalf("err = %v, want sync failure", err)
		}
	})
	t.Run("never policy does not claim durability", func(t *testing.T) {
		dir := t.TempDir()
		buildLog(t, dir, []byte("a"))
		_, ff, _ := openFault(t, dir, Options{Policy: Never})
		if ff.syncs.Load() != 0 {
			t.Fatalf("Never policy fsynced %d times", ff.syncs.Load())
		}
	})
}
