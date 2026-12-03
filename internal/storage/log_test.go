package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"
)

var policies = []Policy{Always, Batch, Never}

func TestEmptyLog(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			dir := t.TempDir()
			l := mustOpen(t, dir, Options{Policy: p})
			if got := l.DurableEnd(); got != 0 {
				t.Fatalf("durableEnd = %d, want 0", got)
			}
			if recs := readAll(t, l); len(recs) != 0 {
				t.Fatalf("read %d records from empty log", len(recs))
			}
			mustClose(t, l)
			l = mustOpen(t, dir, Options{Policy: p})
			defer mustClose(t, l)
			if l.AppendedEnd() != 0 || l.DurableEnd() != 0 {
				t.Fatalf("reopened empty log has marks %d/%d", l.AppendedEnd(), l.DurableEnd())
			}
		})
	}
}

func TestRoundTripAndReopen(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			dir := t.TempDir()
			l := mustOpen(t, dir, Options{Policy: p})
			want := []string{"a", "", "hello world", string(bytes.Repeat([]byte{7}, 5000))}
			for i, s := range want {
				if off := mustAppend(t, l, s); off != uint64(i) {
					t.Fatalf("offset = %d, want %d", off, i)
				}
			}
			check := func(l *Log) {
				recs := readAll(t, l)
				if len(recs) != len(want) {
					t.Fatalf("read %d records, want %d", len(recs), len(want))
				}
				for i, r := range recs {
					if r.Offset != uint64(i) || string(r.Payload) != want[i] || r.Timestamp == 0 {
						t.Fatalf("record %d = {%d %q %d}", i, r.Offset, r.Payload, r.Timestamp)
					}
				}
			}
			check(l)
			mustClose(t, l)

			l = mustOpen(t, dir, Options{Policy: p})
			defer mustClose(t, l)
			check(l)
			if off := mustAppend(t, l, "after reopen"); off != uint64(len(want)) {
				t.Fatalf("offset after reopen = %d, want %d", off, len(want))
			}
		})
	}
}

func TestReadLimits(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{Policy: Never})
	defer mustClose(t, l)
	for i := 0; i < 10; i++ {
		mustAppend(t, l, "0123456789") // 10 bytes each
	}
	tests := []struct {
		name            string
		from            uint64
		max, maxBytes   int
		wantN           int
		wantFirstOffset uint64
	}{
		{"max messages", 0, 3, 1000, 3, 0},
		{"byte limit", 0, 100, 35, 3, 0},
		{"at least one even if over bytes", 2, 100, 1, 1, 2},
		{"from middle to end", 7, 100, 1000, 3, 7},
		{"past end", 10, 100, 1000, 0, 0},
		{"max zero", 0, 0, 1000, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recs, err := l.Read(tc.from, tc.max, tc.maxBytes)
			if err != nil {
				t.Fatal(err)
			}
			if len(recs) != tc.wantN {
				t.Fatalf("got %d records, want %d", len(recs), tc.wantN)
			}
			if tc.wantN > 0 && recs[0].Offset != tc.wantFirstOffset {
				t.Fatalf("first offset %d, want %d", recs[0].Offset, tc.wantFirstOffset)
			}
		})
	}
}

func TestTooLarge(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{Policy: Never})
	defer mustClose(t, l)
	_, err := l.Append(context.Background(), make([]byte, MaxInternalPayload+1))
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if _, err := l.Append(context.Background(), make([]byte, MaxInternalPayload)); err != nil {
		t.Fatalf("max-size append: %v", err)
	}
}

func TestConcurrentAppends(t *testing.T) {
	for _, p := range policies {
		t.Run(p.String(), func(t *testing.T) {
			l := mustOpen(t, t.TempDir(), Options{Policy: p})
			defer mustClose(t, l)
			const writers, each = 8, 40
			var mu sync.Mutex
			got := map[uint64]string{}
			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < each; i++ {
						s := fmt.Sprintf("w%d-%d", w, i)
						off, err := l.Append(context.Background(), []byte(s))
						if err != nil {
							t.Error(err)
							return
						}
						mu.Lock()
						if prev, dup := got[off]; dup {
							t.Errorf("offset %d returned twice (%s, %s)", off, prev, s)
						}
						got[off] = s
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			recs := readAll(t, l)
			if len(recs) != writers*each || len(got) != writers*each {
				t.Fatalf("read %d, acked %d, want %d", len(recs), len(got), writers*each)
			}
			for _, r := range recs {
				if got[r.Offset] != string(r.Payload) {
					t.Fatalf("offset %d: read %q, acked %q", r.Offset, r.Payload, got[r.Offset])
				}
			}
		})
	}
}

// TestBlockedFsync proves that while fsync is in progress, neither the
// publisher's success nor a reader can observe the record.
func TestBlockedFsync(t *testing.T) {
	for _, p := range []Policy{Always, Batch} {
		t.Run(p.String(), func(t *testing.T) {
			l, ff, _ := openFault(t, t.TempDir(), Options{Policy: p, BatchInterval: time.Millisecond})
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock) // runs before Close, even if the test fails early
			ff.setSync(func() error { <-release; return nil })

			done := make(chan error, 1)
			go func() {
				_, err := l.Append(context.Background(), []byte("x"))
				done <- err
			}()
			waitFor(t, "record written", func() bool { return l.AppendedEnd() == 1 })
			waitFor(t, "fsync started", func() bool { return ff.syncs.Load() >= 1 })

			time.Sleep(50 * time.Millisecond)
			select {
			case err := <-done:
				t.Fatalf("Append returned (%v) before fsync finished", err)
			default:
			}
			if recs := readAll(t, l); len(recs) != 0 {
				t.Fatalf("reader saw %d records before fsync finished", len(recs))
			}
			if l.DurableEnd() != 0 {
				t.Fatalf("durableEnd advanced before fsync finished")
			}

			unblock()
			if err := <-done; err != nil {
				t.Fatalf("append after fsync: %v", err)
			}
			if recs := readAll(t, l); len(recs) != 1 {
				t.Fatalf("after fsync read %d records, want 1", len(recs))
			}
		})
	}
}

func TestFailedFsync(t *testing.T) {
	for _, p := range []Policy{Always, Batch} {
		t.Run(p.String(), func(t *testing.T) {
			l, ff, hooks := openFault(t, t.TempDir(), Options{Policy: p, BatchInterval: 20 * time.Millisecond})
			mustAppend(t, l, "before")
			ff.setSync(func() error { return errors.New("injected EIO") })

			const n = 10
			errs := make(chan error, n)
			for i := 0; i < n; i++ {
				go func() {
					_, err := l.Append(context.Background(), []byte("doomed"))
					errs <- err
				}()
			}
			for i := 0; i < n; i++ {
				if err := <-errs; !errors.Is(err, ErrFailed) {
					t.Fatalf("waiter %d: err = %v, want ErrFailed", i, err)
				}
			}
			if _, err := l.Append(context.Background(), []byte("after")); !errors.Is(err, ErrFailed) {
				t.Fatalf("append after failure: err = %v, want ErrFailed", err)
			}
			if hooks.errors.Load() != 1 {
				t.Fatalf("storage errors = %d, want 1", hooks.errors.Load())
			}
			if recs := readAll(t, l); len(recs) != 1 {
				t.Fatalf("read %d records, want only the 1 synced before the failure", len(recs))
			}
		})
	}
}

func TestShortWriteAndWriteError(t *testing.T) {
	tests := []struct {
		name  string
		write func(f *os.File, p []byte) (int, error)
	}{
		{"short write", func(f *os.File, p []byte) (int, error) { return f.Write(p[:len(p)-3]) }},
		{"write error", func(f *os.File, p []byte) (int, error) { return 0, errors.New("injected ENOSPC") }},
	}
	for _, tc := range tests {
		for _, p := range policies {
			t.Run(tc.name+"/"+p.String(), func(t *testing.T) {
				l, ff, hooks := openFault(t, t.TempDir(), Options{Policy: p})
				ff.setWrite(tc.write)
				if _, err := l.Append(context.Background(), []byte("hello")); !errors.Is(err, ErrFailed) {
					t.Fatalf("err = %v, want ErrFailed", err)
				}
				ff.setWrite(nil)
				if _, err := l.Append(context.Background(), []byte("again")); !errors.Is(err, ErrFailed) {
					t.Fatalf("log accepted a write after a failed write: %v", err)
				}
				if l.Err() == nil || hooks.errors.Load() != 1 {
					t.Fatalf("log not marked failed (err=%v, errors=%d)", l.Err(), hooks.errors.Load())
				}
				if l.DurableEnd() != 0 {
					t.Fatalf("durableEnd = %d after failed write", l.DurableEnd())
				}
			})
		}
	}
}

// TestCloseResolvesWaiters checks shutdown: a waiter blocked on a stuck
// fsync gets an error when Close's deadline passes, never a silent hang.
func TestCloseResolvesWaiters(t *testing.T) {
	l, ff, _ := openFault(t, t.TempDir(), Options{Policy: Batch, BatchInterval: time.Millisecond})
	release := make(chan struct{})
	defer close(release)
	ff.setSync(func() error { <-release; return nil })
	done := make(chan error, 1)
	go func() {
		_, err := l.Append(context.Background(), []byte("x"))
		done <- err
	}()
	waitFor(t, "fsync started", func() bool { return ff.syncs.Load() >= 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := l.Close(ctx); err == nil {
		t.Fatal("Close returned nil although fsync never finished")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("waiter got success for a record that was never synced")
		}
	case <-time.After(time.Second):
		t.Fatal("waiter not resolved after Close deadline")
	}
}

func TestCloseFlushesPending(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{Policy: Batch, BatchInterval: time.Hour})
	var wg sync.WaitGroup
	var offs []uint64
	var mu sync.Mutex
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			off, err := l.Append(context.Background(), []byte("p"))
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			offs = append(offs, off)
			mu.Unlock()
		}()
	}
	waitFor(t, "5 appends written", func() bool { return l.AppendedEnd() == 5 })
	mustClose(t, l)
	wg.Wait()
	sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
	if len(offs) != 5 {
		t.Fatalf("only %d of 5 waiters succeeded", len(offs))
	}
}

func TestLockDir(t *testing.T) {
	dir := t.TempDir()
	release, err := LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockDir(dir); err == nil {
		t.Fatal("second LockDir on the same dir succeeded")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	release2, err := LockDir(dir)
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	release2()
}

func TestParsePolicy(t *testing.T) {
	for _, p := range policies {
		got, err := ParsePolicy(p.String())
		if err != nil || got != p {
			t.Fatalf("ParsePolicy(%q) = %v, %v", p, got, err)
		}
	}
	if _, err := ParsePolicy("sometimes"); err == nil {
		t.Fatal("ParsePolicy accepted junk")
	}
}

// Regression test for B7: under Always, an appender whose record another
// flush already made durable must not fsync again.
func TestFlushSkipsWhenAlreadyDurable(t *testing.T) {
	l, ff, _ := openFault(t, t.TempDir(), Options{Policy: Always})
	if _, err := l.Append(context.Background(), []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.write([]byte("b")); err != nil { // appended, not yet durable
		t.Fatal(err)
	}
	tests := []struct {
		need      uint64
		wantSyncs int64
	}{
		{need: 1, wantSyncs: 0}, // record 0 is already durable
		{need: 2, wantSyncs: 1}, // record 1 is not
		{need: 2, wantSyncs: 0}, // now it is
	}
	for _, tc := range tests {
		before := ff.syncs.Load()
		l.flush(tc.need)
		if got := ff.syncs.Load() - before; got != tc.wantSyncs {
			t.Fatalf("flush(%d): %d fsyncs, want %d", tc.need, got, tc.wantSyncs)
		}
	}
}

// Concurrent appenders under Always must share fsyncs (group commit), not
// each pay for one.
func TestAlwaysSharesFsyncs(t *testing.T) {
	l, ff, _ := openFault(t, t.TempDir(), Options{Policy: Always})
	ff.setSync(func() error { time.Sleep(time.Millisecond); return nil })
	const writers, each = 32, 20
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := l.Append(context.Background(), []byte("x")); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	// Each fsync should cover many waiting writers. Before the fix this was
	// close to one fsync per append.
	if syncs := ff.syncs.Load(); syncs > writers*each/4 {
		t.Fatalf("%d fsyncs for %d appends, want <= %d", syncs, writers*each, writers*each/4)
	}
}
