// Package storage is Rail's append-only log: one file per topic, an
// in-memory index, crash recovery and the fsync policies (with group commit).
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/prithvihouse/rail/internal/failpoint"
)

// Policy says when appended records are fsynced.
type Policy int

const (
	// Always fsyncs after every append.
	Always Policy = iota
	// Batch is group commit: one goroutine fsyncs every BatchInterval, or
	// sooner once BatchSize records are waiting.
	Batch
	// Never does not fsync. Unsafe: for benchmarks only.
	Never
)

// ParsePolicy parses "always", "batch" or "never".
func ParsePolicy(s string) (Policy, error) {
	switch s {
	case "always":
		return Always, nil
	case "batch":
		return Batch, nil
	case "never":
		return Never, nil
	}
	return 0, fmt.Errorf("unknown fsync policy %q (want always, batch or never)", s)
}

func (p Policy) String() string {
	return [...]string{"always", "batch", "never"}[p]
}

var (
	// ErrFailed means a write or fsync failed. The file and page-cache state
	// are unknown, so the log refuses writes until a restart runs recovery.
	ErrFailed = errors.New("log failed")
	// ErrClosed means the log is shutting down or closed.
	ErrClosed = errors.New("log closed")
	// ErrTooLarge means a payload exceeds MaxInternalPayload.
	ErrTooLarge = errors.New("payload too large")
)

// Options configures a Log. Zero values get defaults.
type Options struct {
	Name          string // used in logs and hooks, normally the topic
	Policy        Policy
	BatchInterval time.Duration // default 5ms
	BatchSize     int           // default 256
	Repair        bool          // truncate at the first bad record, even mid-log
	Hooks         Hooks
	Logger        *slog.Logger
	OpenFile      func(path string) (File, error) // default OpenOSFile
}

// Log is an append-only, crash-recoverable record log.
//
// Lock ordering: syncMu, then mu. Code holding mu never waits for an fsync,
// so appenders and readers are never blocked behind a slow disk flush.
type Log struct {
	opts Options
	f    File

	// syncMu serializes fsyncs and guards f.Close against a running fsync.
	syncMu sync.Mutex

	mu sync.Mutex
	// index[o] is the file position of record o. Records are never moved or
	// rewritten, so a reader may use a copied slice header outside mu.
	index []int64
	size  int64 // end of the last appended record
	// appendedEnd and durableEnd are exclusive high-water marks:
	// record o exists if o < appendedEnd and is durable if o < durableEnd.
	// Always 0 <= durableEnd <= appendedEnd. appendedEnd == len(index).
	appendedEnd uint64
	durableEnd  uint64
	failed      error
	closed      bool
	// durableCh is closed (and replaced) whenever durableEnd advances or the
	// log fails, waking every waiting appender to recheck.
	durableCh chan struct{}
	buf       []byte // encode buffer, reused under mu

	kick, full, stop chan struct{} // flusher signals (Batch only)
}

// Open opens or creates the log in dir, running recovery on an existing file.
func Open(dir string, opts Options) (*Log, error) {
	opts = withDefaults(opts)
	path := filepath.Join(dir, "log")
	if err := createIfMissing(dir, path); err != nil {
		return nil, err
	}
	f, err := opts.OpenFile(path)
	if err != nil {
		return nil, fmt.Errorf("open log %s: %w", path, err)
	}
	rec, err := recoverLog(f, opts.Repair, opts.Logger.With("log", opts.Name))
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("recover log %s: %w", path, err)
	}
	if rec.truncated {
		opts.Hooks.RecoveryTruncation(opts.Name)
	}
	// Records found after a process crash may exist only in the page cache.
	// They must be synced before we call them durable and serve them.
	if opts.Policy != Never && len(rec.index) > 0 {
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, fmt.Errorf("sync recovered log %s: %w", path, err)
		}
	}
	n := uint64(len(rec.index))
	l := &Log{
		opts: opts, f: f,
		index: rec.index, size: rec.size,
		appendedEnd: n, durableEnd: n,
		durableCh: make(chan struct{}),
		kick:      make(chan struct{}, 1),
		full:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
	}
	if opts.Policy == Batch {
		go l.runFlusher()
	}
	return l, nil
}

func withDefaults(o Options) Options {
	if o.BatchInterval <= 0 {
		o.BatchInterval = 5 * time.Millisecond
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 256
	}
	if o.Hooks == nil {
		o.Hooks = NopHooks{}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.OpenFile == nil {
		o.OpenFile = OpenOSFile
	}
	return o
}

// createIfMissing creates a new log file with its header via temp file and
// rename, so a crash can never leave a log file without a full header.
func createIfMissing(dir, path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat %s: %w", path, err)
	}
	if err := MkdirDurable(dir); err != nil {
		return err
	}
	return WriteFileAtomic(path, encodeFileHeader(), nil)
}

// Append writes payload as the next record and returns its offset. Under
// Always and Batch it returns only after the record is fsynced. An error
// does not mean the record was not saved: after a crash it may still exist.
func (l *Log) Append(ctx context.Context, payload []byte) (uint64, error) {
	if len(payload) > MaxInternalPayload {
		return 0, fmt.Errorf("%w: %d bytes", ErrTooLarge, len(payload))
	}
	off, err := l.write(payload)
	if err != nil {
		return 0, err
	}
	failpoint.Inject("after_append_before_sync")
	switch l.opts.Policy {
	case Never:
		return off, nil
	case Always:
		l.flush(off + 1)
	}
	if err := l.waitDurable(ctx, off); err != nil {
		return 0, err
	}
	return off, nil
}

// write appends the encoded record to the file under mu.
func (l *Log) write(payload []byte) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed != nil {
		return 0, l.failed
	}
	if l.closed {
		return 0, ErrClosed
	}
	off := l.appendedEnd
	l.buf = appendRecord(l.buf[:0], off, time.Now().UnixNano(), payload)
	n, err := l.f.Write(l.buf)
	if err == nil && n != len(l.buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		// Part of the record may be on disk. We can't know, so stop writing.
		l.failLocked(fmt.Errorf("write: %w", err))
		return 0, l.failed
	}
	l.index = append(l.index, l.size)
	l.size += int64(n)
	l.appendedEnd++
	switch l.opts.Policy {
	case Never:
		// No fsync: records are visible as soon as they are written.
		l.durableEnd = l.appendedEnd
	case Batch:
		signal(l.kick)
		if l.appendedEnd-l.durableEnd >= uint64(l.opts.BatchSize) {
			signal(l.full)
		}
	}
	return off, nil
}

// waitDurable blocks until record off is durable or the log fails. It never
// holds mu while waiting.
func (l *Log) waitDurable(ctx context.Context, off uint64) error {
	for {
		l.mu.Lock()
		durable, failed, ch := off < l.durableEnd, l.failed, l.durableCh
		l.mu.Unlock()
		if durable {
			return nil
		}
		if failed != nil {
			return failed
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("wait for fsync: %w", ctx.Err())
		}
	}
}

// flush fsyncs everything appended so far and advances durableEnd to the
// boundary captured before the fsync started. Records appended during the
// fsync are left for the next flush.
//
// need is the exclusive end the caller waits for. If another flush already
// made it durable while the caller queued on syncMu, there is nothing to do:
// fsyncing anyway would make every queued appender pay for an fsync of other
// appenders' records (see BUGS.md B7).
func (l *Log) flush(need uint64) {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()

	l.mu.Lock()
	if l.failed != nil || l.durableEnd >= need || l.durableEnd == l.appendedEnd {
		l.mu.Unlock()
		return
	}
	boundary := l.appendedEnd
	batch := boundary - l.durableEnd
	l.mu.Unlock()

	start := time.Now()
	err := l.f.Sync()
	l.opts.Hooks.FsyncDuration(l.opts.Name, time.Since(start))

	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.failLocked(fmt.Errorf("fsync: %w", err))
		return
	}
	if l.failed != nil {
		// A write failed while we synced; the file state is unknown.
		return
	}
	failpoint.Inject("after_sync_before_response")
	l.opts.Hooks.BatchSize(l.opts.Name, int(batch))
	l.durableEnd = boundary
	l.wakeLocked()
}

// runFlusher is the group-commit goroutine. It sleeps until a record is
// waiting, then fsyncs after BatchInterval or as soon as BatchSize records
// are waiting, so many appenders share one fsync.
func (l *Log) runFlusher() {
	for {
		select {
		case <-l.stop:
			return
		case <-l.kick:
		}
		t := time.NewTimer(l.opts.BatchInterval)
		select {
		case <-l.stop:
			t.Stop()
			return
		case <-t.C:
		case <-l.full:
			t.Stop()
		}
		l.flush(math.MaxUint64)
	}
}

func (l *Log) failLocked(err error) {
	if l.failed != nil {
		return
	}
	l.failed = fmt.Errorf("%w: %s: %v", ErrFailed, l.opts.Name, err)
	l.opts.Logger.Error("storage: log failed, rejecting writes until restart",
		"log", l.opts.Name, "err", err)
	l.opts.Hooks.StorageError(l.opts.Name)
	l.wakeLocked()
}

func (l *Log) wakeLocked() {
	close(l.durableCh)
	l.durableCh = make(chan struct{})
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Read returns up to max durable records starting at from, stopping before
// maxBytes of payload unless that would return nothing. Only records below
// durableEnd are visible, so a reader never sees data that could vanish in
// a crash.
func (l *Log) Read(from uint64, max, maxBytes int) ([]Record, error) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, ErrClosed
	}
	end := l.durableEnd
	if from >= end || max <= 0 {
		l.mu.Unlock()
		return nil, nil
	}
	start := l.index[from]
	stop, n, total := start, 0, 0
	for o := from; o < end && n < max; o++ {
		next := l.size
		if o+1 < uint64(len(l.index)) {
			next = l.index[o+1]
		}
		plen := int(next - l.index[o] - recordHeaderSize)
		if n > 0 && total+plen > maxBytes {
			break
		}
		total += plen
		stop = next
		n++
	}
	l.mu.Unlock()

	buf := make([]byte, stop-start)
	if got, err := l.f.ReadAt(buf, start); got < len(buf) {
		return nil, fmt.Errorf("read %s at %d: %w", l.opts.Name, start, err)
	}
	recs := make([]Record, 0, n)
	for i := 0; i < n; i++ {
		rec, size, err := parseRecord(buf)
		if err != nil {
			return nil, fmt.Errorf("read %s offset %d: %w", l.opts.Name, from+uint64(i), err)
		}
		if rec.Offset != from+uint64(i) {
			return nil, fmt.Errorf("read %s: offset %d at index %d", l.opts.Name, rec.Offset, from+uint64(i))
		}
		recs = append(recs, rec)
		buf = buf[size:]
	}
	return recs, nil
}

// DurableEnd returns the exclusive durable high-water mark: every offset
// below it is synced (or, under Never, written) and readable.
func (l *Log) DurableEnd() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.durableEnd
}

// AppendedEnd returns the exclusive mark of records written to the file.
func (l *Log) AppendedEnd() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.appendedEnd
}

// Err returns the failure that stopped the log, or nil.
func (l *Log) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.failed
}

// Close stops new appends, flushes, and resolves every waiting appender
// with success or an error. If the flush has not finished when ctx ends,
// waiters get an error and the file is left open (an fsync may be stuck in
// the kernel; closing under it is unsafe).
func (l *Log) Close(ctx context.Context) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	l.mu.Unlock()
	close(l.stop)

	if l.opts.Policy != Never {
		done := make(chan struct{})
		go func() { l.flush(math.MaxUint64); close(done) }()
		select {
		case <-done:
		case <-ctx.Done():
			l.mu.Lock()
			l.failLocked(errors.New("shutdown deadline passed before fsync finished"))
			l.mu.Unlock()
			return fmt.Errorf("close %s: %w", l.opts.Name, ctx.Err())
		}
	}
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	l.mu.Lock()
	if l.failed == nil {
		l.failed = ErrClosed // anyone still waiting gets an error, never silence
	}
	l.wakeLocked()
	l.mu.Unlock()
	if err := l.f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", l.opts.Name, err)
	}
	return nil
}
