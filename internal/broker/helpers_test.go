package broker

import (
	"context"
	"io"
	"log/slog"
	"testing"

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
