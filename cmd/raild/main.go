// Command raild runs the Rail broker.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prithvihouse/rail/internal/broker"
	"github.com/prithvihouse/rail/internal/server"
	"github.com/prithvihouse/rail/internal/storage"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	if err := run(os.Args[1:], logger); err != nil {
		logger.Error("raild failed", "err", err)
		os.Exit(1)
	}
}

func run(args []string, logger *slog.Logger) error {
	cfg, err := parseFlags(args)
	if err != nil {
		return err
	}
	cfg.Logger = logger
	if cfg.Broker.Policy == storage.Never {
		logger.Warn("fsync=never: NO DURABILITY. Acknowledged messages can be lost on any crash. Benchmarks only.")
	}
	r, err := server.Start(cfg)
	if err != nil {
		return err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	got := <-sig
	logger.Info("signal received", "signal", got.String())
	return r.Shutdown()
}

func parseFlags(args []string) (server.Config, error) {
	fs := flag.NewFlagSet("raild", flag.ContinueOnError)
	lim := broker.DefaultLimits()
	var cfg server.Config
	var policy string
	fs.StringVar(&cfg.Broker.DataDir, "data", "data", "data directory")
	fs.StringVar(&cfg.Addr, "addr", server.DefaultAddr, "gRPC listen address (keep it on loopback: no auth or TLS)")
	fs.StringVar(&cfg.MetricsAddr, "metrics-addr", server.DefaultMetricsAddr, "Prometheus /metrics address (empty disables)")
	fs.BoolVar(&cfg.Pprof, "pprof", false, "serve /debug/pprof/ on the metrics address (profiling only)")
	fs.StringVar(&policy, "fsync", "always", "fsync policy: always, batch, or never (unsafe)")
	fs.DurationVar(&cfg.Broker.BatchInterval, "batch-interval", 5*time.Millisecond, "group-commit interval (fsync=batch)")
	fs.IntVar(&cfg.Broker.BatchSize, "batch-size", 256, "fsync as soon as this many records wait (fsync=batch)")
	fs.BoolVar(&cfg.Broker.Repair, "repair", false, "truncate logs at the first bad record; ACKNOWLEDGED DATA MAY BE LOST")
	fs.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 10*time.Second, "time to resolve pending publishes on shutdown")
	fs.DurationVar(&cfg.Broker.CheckpointInterval, "checkpoint-interval", 100*time.Millisecond, "how often consumer checkpoints are persisted")
	fs.IntVar(&cfg.Broker.MaxAttempts, "max-attempts", 3, "deliveries before a message is dead-lettered")
	fs.DurationVar(&cfg.Broker.DefaultLease, "default-lease", 30*time.Second, "lease when a Consume request gives none")
	fs.IntVar(&lim.MaxPayload, "max-payload", lim.MaxPayload, "max client payload bytes")
	fs.IntVar(&lim.MaxReadMessages, "max-read-messages", lim.MaxReadMessages, "max messages per Read/Consume")
	fs.IntVar(&lim.MaxReadBytes, "max-read-bytes", lim.MaxReadBytes, "max payload bytes per Read/Consume")
	fs.IntVar(&lim.MaxInFlight, "max-in-flight", lim.MaxInFlight, "max leased messages per group")
	fs.Uint64Var(&lim.MaxUncommitted, "max-uncommitted", lim.MaxUncommitted, "max next-committed window per group")
	fs.Int64Var(&lim.MaxPendingPerTopic, "max-pending-per-topic", lim.MaxPendingPerTopic, "max publishes waiting for fsync per topic")
	fs.Int64Var(&lim.MaxPendingBytes, "max-pending-bytes", lim.MaxPendingBytes, "max payload bytes waiting for fsync, broker-wide")
	fs.IntVar(&lim.MaxTopics, "max-topics", lim.MaxTopics, "max topics")
	fs.IntVar(&lim.MaxGroupsPerTopic, "max-groups", lim.MaxGroupsPerTopic, "max consumer groups per topic")
	fs.Uint64Var(&lim.MinFreeBytes, "min-free-bytes", lim.MinFreeBytes, "refuse publishes below this much free disk")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	p, err := storage.ParsePolicy(policy)
	if err != nil {
		return cfg, err
	}
	if lim.MaxPayload > storage.MaxPayload {
		return cfg, fmt.Errorf("-max-payload cannot exceed %d", storage.MaxPayload)
	}
	cfg.Broker.Policy = p
	cfg.Broker.Limits = lim
	return cfg, nil
}
