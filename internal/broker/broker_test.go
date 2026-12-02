package broker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

func TestPublishReadReopen(t *testing.T) {
	dir := t.TempDir()
	b := openBroker(t, testOptions(dir))
	for i, p := range []string{"one", "two", "three"} {
		if off := mustPublish(t, b, "orders", p); off != uint64(i) {
			t.Fatalf("offset = %d, want %d", off, i)
		}
	}
	mustPublish(t, b, "other", "x")
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	b = openBroker(t, testOptions(dir))
	recs, err := b.Read("orders", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || string(recs[0].Payload) != "two" || string(recs[1].Payload) != "three" {
		t.Fatalf("read after reopen = %+v", recs)
	}
	stats := b.Stats()
	if len(stats) != 2 || stats[0].Name != "orders" || stats[0].DurableEnd != 3 || stats[1].Name != "other" {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestErrorKinds(t *testing.T) {
	b := openBroker(t, testOptions(t.TempDir()))
	mustPublish(t, b, "orders", "x")
	tests := []struct {
		name string
		call func() error
		want error
	}{
		{"publish bad name", func() error { _, err := b.Publish(context.Background(), "Bad/Name", nil); return err }, ErrInvalidArgument},
		{"publish to internal topic", func() error {
			_, err := b.Publish(context.Background(), DLQName("orders", "g"), []byte("x"))
			return err
		}, ErrPermissionDenied},
		{"publish too large", func() error {
			_, err := b.Publish(context.Background(), "orders", make([]byte, storage.MaxPayload+1))
			return err
		}, ErrResourceExhausted},
		{"read unknown topic", func() error { _, err := b.Read("nope", 0, 1); return err }, ErrNotFound},
		{"read bad name", func() error { _, err := b.Read("../x", 0, 1); return err }, ErrInvalidArgument},
		{"read unknown internal topic", func() error { _, err := b.Read(DLQName("orders", "g"), 0, 1); return err }, ErrNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestMaxPayloadAccepted(t *testing.T) {
	b := openBroker(t, testOptions(t.TempDir()))
	if _, err := b.Publish(context.Background(), "big", make([]byte, storage.MaxPayload)); err != nil {
		t.Fatalf("1 MiB publish: %v", err)
	}
}

func TestPublishLimits(t *testing.T) {
	t.Run("topic limit", func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.Limits.MaxTopics = 2
		b := openBroker(t, opts)
		mustPublish(t, b, "a", "x")
		mustPublish(t, b, "b", "x")
		if _, err := b.Publish(context.Background(), "c", []byte("x")); !errors.Is(err, ErrResourceExhausted) {
			t.Fatalf("third topic: err = %v", err)
		}
		mustPublish(t, b, "a", "existing topics still work")
	})
	t.Run("min free disk", func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.Limits.MinFreeBytes = 1 << 62
		b := openBroker(t, opts)
		_, err := b.Publish(context.Background(), "a", []byte("x"))
		if !errors.Is(err, ErrResourceExhausted) || !strings.Contains(err.Error(), "free") {
			t.Fatalf("err = %v", err)
		}
	})
	// The pending limits are tested with a slow group commit so the first
	// publish is still waiting for fsync when the second arrives.
	slow := func(t *testing.T, mutate func(*Limits)) *Broker {
		opts := testOptions(t.TempDir())
		opts.Policy = storage.Batch
		opts.BatchInterval = 300 * time.Millisecond
		mutate(&opts.Limits)
		return openBroker(t, opts)
	}
	blockedSecond := func(t *testing.T, b *Broker, payload []byte) {
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := b.Publish(context.Background(), "t", payload); err != nil {
				t.Errorf("first publish: %v", err)
			}
		}()
		time.Sleep(50 * time.Millisecond) // first publish is now waiting for fsync
		if _, err := b.Publish(context.Background(), "t", payload); !errors.Is(err, ErrResourceExhausted) {
			t.Errorf("second publish: err = %v, want ResourceExhausted", err)
		}
		wg.Wait()
		if _, err := b.Publish(context.Background(), "t", payload); err != nil {
			t.Errorf("publish after the first finished: %v", err)
		}
	}
	t.Run("pending publishes per topic", func(t *testing.T) {
		b := slow(t, func(l *Limits) { l.MaxPendingPerTopic = 1 })
		mustPublish(t, b, "t", "create topic first")
		blockedSecond(t, b, []byte("x"))
	})
	t.Run("pending bytes broker-wide", func(t *testing.T) {
		b := slow(t, func(l *Limits) { l.MaxPendingBytes = 15 })
		blockedSecond(t, b, []byte("0123456789"))
	})
}

func TestSecondBrokerOnSameDirFails(t *testing.T) {
	dir := t.TempDir()
	openBroker(t, testOptions(dir))
	if _, err := Open(testOptions(dir)); err == nil || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("second Open: err = %v, want lock error", err)
	}
}

func TestUnavailableAfterShutdown(t *testing.T) {
	b := openBroker(t, testOptions(t.TempDir()))
	mustPublish(t, b, "t", "x")
	b.BeginShutdown()
	if _, err := b.Publish(context.Background(), "t", []byte("x")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("publish during shutdown: %v", err)
	}
}

// Regression test for B2: a second Close panicked (close of closed channel).
func TestCloseTwice(t *testing.T) {
	b, err := Open(testOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
