package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

// recovery measures how long opening (recovering) a log takes and how
// much memory its index uses, for logs of 10K, 100K and 1M records.
func recovery() error {
	fmt.Println("| records | file size | open, fsync=never (scan only) | open, fsync=always (scan + 1 fsync) | index heap | 8 B x records |")
	fmt.Println("|---|---|---|---|---|---|")
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, n := range []int{10_000, 100_000, 1_000_000} {
		dir, err := os.MkdirTemp("", "rail-recovery-")
		if err != nil {
			return err
		}
		if err := fill(dir, n, quiet); err != nil {
			return err
		}
		fi, _ := os.Stat(filepath.Join(dir, "log"))
		never, heap, err := timeOpen(dir, storage.Never, quiet)
		if err != nil {
			return err
		}
		always, _, err := timeOpen(dir, storage.Always, quiet)
		if err != nil {
			return err
		}
		fmt.Printf("| %d | %.1f MiB | %s | %s | %.2f MiB | %.2f MiB |\n", n, float64(fi.Size())/(1<<20),
			never.Round(time.Millisecond/10), always.Round(time.Millisecond/10), float64(heap)/(1<<20), float64(8*n)/(1<<20))
		os.RemoveAll(dir)
	}
	return nil
}

// fill writes n 128-byte records (fixture JSON) without fsync.
func fill(dir string, n int, logger *slog.Logger) error {
	l, err := storage.Open(dir, storage.Options{Policy: storage.Never, Logger: logger})
	if err != nil {
		return err
	}
	p := payloads(128)
	for i := 0; i < n; i++ {
		if _, err := l.Append(context.Background(), p[i%len(p)]); err != nil {
			return err
		}
	}
	return l.Close(context.Background())
}

// timeOpen opens the log 5 times and returns the median open time and the
// heap growth of the last open (the index is nearly all of it).
func timeOpen(dir string, p storage.Policy, logger *slog.Logger) (time.Duration, uint64, error) {
	var times []time.Duration
	var heap uint64
	for i := 0; i < 5; i++ {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		start := time.Now()
		l, err := storage.Open(dir, storage.Options{Policy: p, Logger: logger})
		took := time.Since(start)
		if err != nil {
			return 0, 0, err
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		heap = after.HeapAlloc - before.HeapAlloc
		times = append(times, took)
		l.Close(context.Background())
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	return times[len(times)/2], heap, nil
}
