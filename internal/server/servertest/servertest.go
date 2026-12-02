// Package servertest starts in-process Rail brokers for tests.
package servertest

import (
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/broker"
	"github.com/prithvihouse/rail/internal/server"
	"github.com/prithvihouse/rail/internal/storage"
)

// Start starts an in-process broker on a random loopback port with
// the given data dir, and shuts it down when the test ends. mutate may
// adjust the config first.
func Start(t testing.TB, dir string, mutate func(*server.Config)) *server.Running {
	t.Helper()
	lim := broker.DefaultLimits()
	lim.MinFreeBytes = 0
	cfg := server.Config{
		Addr:        "127.0.0.1:0",
		MetricsAddr: "127.0.0.1:0",
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Broker:      broker.Options{DataDir: dir, Policy: storage.Always, Limits: lim},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	r, err := server.Start(cfg)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() { r.Shutdown() })
	return r
}

// Dial returns a client for addr, closed when the test ends.
func Dial(t testing.TB, addr string) railv1.BrokerClient {
	t.Helper()
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(server.MaxMsgSize), grpc.MaxCallSendMsgSize(server.MaxMsgSize)))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return railv1.NewBrokerClient(conn)
}
