package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prithvihouse/rail/fixtures"
)

// client is one system under test (Rail or Redis Streams).
type client interface {
	Publish(ctx context.Context, payload []byte) error
	// Consume returns a batch of payloads and a function that acks them.
	Consume(ctx context.Context, consumer int) ([][]byte, func(context.Context) error, error)
	Close()
}

// loadConfig is one benchmark cell.
type loadConfig struct {
	Producers, Consumers, Payload int
	Warmup, Duration              time.Duration
}

// result is what one run measured inside the measurement window.
type result struct {
	PublishPerSec, ConsumePerSec float64
	P50, P95, P99, E2EP99        time.Duration
	Errors                       int64
}

// payloads builds bench payloads from fixture events: each starts with an
// 8-byte send timestamp (for end-to-end latency), followed by event JSON
// padded or cut to the payload size.
func payloads(size int) [][]byte {
	events := fixtures.Generate(fixtures.Config{Seed: 1}).Events
	out := make([][]byte, 0, 256)
	for _, e := range events[:256] {
		j, _ := json.Marshal(e)
		p := make([]byte, size)
		n := copy(p[8:], j)
		for i := 8 + n; i < size; i++ {
			p[i] = ' '
		}
		out = append(out, p)
	}
	return out
}

// runLoad drives closed-loop producers (each waits for its publish to
// return before sending the next) and consumers for warmup+duration, and
// measures only the window after warmup.
func runLoad(c client, cfg loadConfig) result {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	winStart, winEnd := start.Add(cfg.Warmup), start.Add(cfg.Warmup+cfg.Duration)
	in := func(t time.Time) bool { return !t.Before(winStart) && t.Before(winEnd) }

	var errs, consumed atomic.Int64
	pubLat := make([][]time.Duration, cfg.Producers)
	var e2eMu sync.Mutex
	var e2e []time.Duration
	var wg sync.WaitGroup
	base := payloads(cfg.Payload)

	for p := 0; p < cfg.Producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, cfg.Payload)
			for i := p; ctx.Err() == nil; i++ {
				copy(buf, base[i%len(base)])
				sent := time.Now()
				binary.BigEndian.PutUint64(buf, uint64(sent.UnixNano()))
				err := c.Publish(ctx, buf)
				done := time.Now()
				if !in(sent) || !in(done) {
					continue
				}
				if err != nil {
					errs.Add(1)
					continue
				}
				pubLat[p] = append(pubLat[p], done.Sub(sent))
			}
		}()
	}
	for k := 0; k < cfg.Consumers; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var local []time.Duration
			for ctx.Err() == nil {
				msgs, ack, err := c.Consume(ctx, k)
				now := time.Now()
				if err != nil {
					if ctx.Err() == nil && in(now) {
						errs.Add(1)
					}
					continue
				}
				if err := ack(ctx); err != nil && ctx.Err() == nil && in(now) {
					errs.Add(1)
				}
				if !in(now) {
					continue
				}
				consumed.Add(int64(len(msgs)))
				for _, m := range msgs {
					sent := time.Unix(0, int64(binary.BigEndian.Uint64(m)))
					if in(sent) {
						local = append(local, now.Sub(sent))
					}
				}
			}
			e2eMu.Lock()
			e2e = append(e2e, local...)
			e2eMu.Unlock()
		}()
	}
	time.Sleep(time.Until(winEnd))
	cancel()
	wg.Wait()

	var all []time.Duration
	for _, l := range pubLat {
		all = append(all, l...)
	}
	secs := cfg.Duration.Seconds()
	return result{
		PublishPerSec: float64(len(all)) / secs,
		ConsumePerSec: float64(consumed.Load()) / secs,
		P50:           pct(all, 50), P95: pct(all, 95), P99: pct(all, 99),
		E2EP99: pct(e2e, 99),
		Errors: errs.Load(),
	}
}

func pct(d []time.Duration, p int) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	i := (len(d)*p + 99) / 100
	return d[min(max(i-1, 0), len(d)-1)]
}
