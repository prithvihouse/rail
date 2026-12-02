package broker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func testOptions(dir string) Options {
	lim := DefaultLimits()
	lim.MinFreeBytes = 0
	return Options{DataDir: dir, Policy: storage.Always, Limits: lim, Logger: quietLogger}
}

func openBroker(t *testing.T, opts Options) *Broker {
	t.Helper()
	b, err := Open(opts)
	if err != nil {
		t.Fatalf("open broker: %v", err)
	}
	t.Cleanup(func() { b.Close(context.Background()) })
	return b
}

func mustPublish(t *testing.T, b *Broker, topic, payload string) uint64 {
	t.Helper()
	off, err := b.Publish(context.Background(), topic, []byte(payload))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return off
}

// fakeClock is a Clock that only moves when the test says so.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// groupOptions returns options with a fake clock and a checkpoint interval
// long enough that only Close (or an explicit persist) writes checkpoints.
func groupOptions(t *testing.T, dir string) (Options, *fakeClock) {
	t.Helper()
	clk := newFakeClock()
	o := testOptions(dir)
	o.Clock = clk
	o.CheckpointInterval = time.Hour
	return o, clk
}

func consume(t *testing.T, b *Broker, topic, group string, max int) []Message {
	t.Helper()
	msgs, err := b.Consume(context.Background(), topic, group, max, time.Second)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	return msgs
}

func offsets(msgs []Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Offset
	}
	return out
}

func handles(msgs ...Message) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.Handle
	}
	return out
}

func ack(t *testing.T, b *Broker, topic, group string, hs ...string) []HandleResult {
	t.Helper()
	res, err := b.Ack(topic, group, hs)
	if err != nil {
		t.Fatalf("ack: %v", err)
	}
	return res
}

func publishN(t *testing.T, b *Broker, topic string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		mustPublish(t, b, topic, fmt.Sprintf("m%d", i))
	}
}

func groupStat(t *testing.T, b *Broker, topic, group string) GroupStats {
	t.Helper()
	for _, ts := range b.Stats() {
		if ts.Name != topic {
			continue
		}
		for _, g := range ts.Groups {
			if g.Name == group {
				return g
			}
		}
	}
	t.Fatalf("no stats for %s/%s", topic, group)
	return GroupStats{}
}

// checkOneLeasePerOffset asserts the structural invariant behind "at most
// one valid lease per message per group": every in-flight offset has
// exactly one live handle (or none while dying) and every handle points at
// an in-flight offset whose lease carries that same handle.
func checkOneLeasePerOffset(t *testing.T, g *group) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	for h, off := range g.handles {
		l, ok := g.inFlight[off]
		if !ok || l.handle != h {
			t.Fatalf("handle %s points at offset %d whose lease has handle %v", h, off, l)
		}
	}
	live := 0
	for _, l := range g.inFlight {
		if !l.dying {
			live++
		}
	}
	if live != len(g.handles) {
		t.Fatalf("%d live leases but %d handles", live, len(g.handles))
	}
}
