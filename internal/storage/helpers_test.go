package storage

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// faultFile wraps a real file so tests can block or fail Sync and Write.
type faultFile struct {
	*os.File
	syncs   atomic.Int64
	mu      sync.Mutex
	syncFn  func() error
	writeFn func(f *os.File, p []byte) (int, error)
}

func (f *faultFile) Sync() error {
	f.syncs.Add(1)
	f.mu.Lock()
	fn := f.syncFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(); err != nil {
			return err
		}
	}
	return f.File.Sync()
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	fn := f.writeFn
	f.mu.Unlock()
	if fn != nil {
		return fn(f.File, p)
	}
	return f.File.Write(p)
}

func (f *faultFile) setSync(fn func() error) {
	f.mu.Lock()
	f.syncFn = fn
	f.mu.Unlock()
}

func (f *faultFile) setWrite(fn func(*os.File, []byte) (int, error)) {
	f.mu.Lock()
	f.writeFn = fn
	f.mu.Unlock()
}

// countingHooks counts storage events.
type countingHooks struct {
	errors, truncations, fsyncs atomic.Int64
}

func (h *countingHooks) StorageError(string)                 { h.errors.Add(1) }
func (h *countingHooks) RecoveryTruncation(string)           { h.truncations.Add(1) }
func (h *countingHooks) FsyncDuration(string, time.Duration) { h.fsyncs.Add(1) }
func (h *countingHooks) BatchSize(string, int)               {}

// openFault opens a log whose file is a faultFile.
func openFault(t *testing.T, dir string, opts Options) (*Log, *faultFile, *countingHooks) {
	t.Helper()
	ff := &faultFile{}
	opts.OpenFile = func(path string) (File, error) {
		f, err := OpenOSFile(path)
		if err != nil {
			return nil, err
		}
		ff.File = f.(*os.File)
		return ff, nil
	}
	h := &countingHooks{}
	opts.Hooks = h
	opts.Logger = quietLogger
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { l.Close(context.Background()) })
	return l, ff, h
}

func mustOpen(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	opts.Logger = quietLogger
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l
}

func mustAppend(t *testing.T, l *Log, payload string) uint64 {
	t.Helper()
	off, err := l.Append(context.Background(), []byte(payload))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	return off
}

func mustClose(t *testing.T, l *Log) {
	t.Helper()
	if err := l.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func readAll(t *testing.T, l *Log) []Record {
	t.Helper()
	recs, err := l.Read(0, 1<<30, 1<<30)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return recs
}

func logPath(dir string) string { return filepath.Join(dir, "log") }

// waitFor polls cond for up to 5s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// memFile is an in-memory File for fuzzing recovery.
type memFile struct{ data []byte }

func (m *memFile) Write(p []byte) (int, error) { m.data = append(m.data, p...); return len(p), nil }
func (m *memFile) Sync() error                 { return nil }
func (m *memFile) Close() error                { return nil }
func (m *memFile) Truncate(n int64) error      { m.data = m.data[:n]; return nil }
func (m *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n := copy(p, m.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
