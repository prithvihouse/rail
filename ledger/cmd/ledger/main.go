// Command ledger is the payments ledger: it generates fake fixture data,
// publishes it to Rail, consumes it into a double-entry ledger, and
// reconciles the ledger against a fake bank statement.
//
//	ledger gen       -seed N -out DIR            write events.jsonl and bank.csv
//	ledger publish   -events FILE                publish each line to Rail
//	ledger consume   [-idle-exit 2s]             apply events from Rail
//	ledger reconcile -bank FILE                  print the reconciliation report
//	ledger migrate   [-fresh]                    create/upgrade the schema
//
// Every data value is fake: no real money, cards, names or bank details.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/fixtures"
	"github.com/prithvihouse/rail/ledger/internal/ledger"
)

const defaultDB = "postgres://rail:rail@127.0.0.1:55432/ledger?sslmode=disable"

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], logger); err != nil {
		logger.Error("ledger failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: ledger gen|publish|consume|reconcile|migrate [flags]")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	db := fs.String("db", envOr("LEDGER_DATABASE_URL", defaultDB), "PostgreSQL URL")
	schema := fs.String("schema", "ledger", "PostgreSQL schema")
	addr := fs.String("addr", "127.0.0.1:7070", "Rail broker address")
	topic := fs.String("topic", "payments", "Rail topic")
	group := fs.String("group", "ledger", "Rail consumer group")

	seed := fs.Uint64("seed", 1, "gen: random seed")
	out := fs.String("out", ".", "gen: output directory")
	days := fs.Int("days", 3, "gen: days of activity")
	perDay := fs.Int("payments", 100, "gen: payments per day")
	missing := fs.Int("missing", 1, "gen: bank lines to drop")
	dups := fs.Int("duplicated", 1, "gen: bank lines to duplicate")
	wrong := fs.Int("wrong", 1, "gen: bank lines with a wrong amount")
	events := fs.String("events", "events.jsonl", "publish: events file")
	bank := fs.String("bank", "bank.csv", "reconcile: bank statement CSV")
	idle := fs.Duration("idle-exit", 0, "consume: exit after this long without messages (0 = run until signalled)")
	lease := fs.Duration("lease", 30*time.Second, "consume: lease duration")
	batch := fs.Int("batch", 50, "consume: messages per Consume call")
	fresh := fs.Bool("fresh", false, "migrate: drop the schema first")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	switch args[0] {
	case "gen":
		return gen(fixtures.Config{Seed: *seed, Days: *days, PaymentsPerDay: *perDay,
			MissingLines: *missing, DuplicatedLines: *dups, WrongAmounts: *wrong}, *out)
	case "publish":
		return publish(ctx, *addr, *topic, *events)
	case "migrate":
		s, err := ledger.Open(ctx, *db, *schema, *fresh)
		if err == nil {
			s.Close()
		}
		return err
	case "consume":
		s, err := ledger.Open(ctx, *db, *schema, false)
		if err != nil {
			return err
		}
		defer s.Close()
		conn, err := dial(*addr)
		if err != nil {
			return err
		}
		defer conn.Close()
		c := &ledger.Consumer{Store: s, Client: railv1.NewBrokerClient(conn), Topic: *topic, Group: *group,
			Lease: *lease, Batch: *batch, Logger: logger}
		return c.Run(ctx, *idle)
	case "reconcile":
		return reconcile(ctx, *db, *schema, *bank)
	}
	return fmt.Errorf("unknown command %q", args[0])
}

func gen(cfg fixtures.Config, dir string) error {
	d := fixtures.Generate(cfg)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(dir, "events.jsonl"), func(f *os.File) error { return fixtures.WriteEvents(f, d.Events) }); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(dir, "bank.csv"), func(f *os.File) error { return fixtures.WriteBankCSV(f, d.Bank) }); err != nil {
		return err
	}
	fmt.Printf("wrote %d events and %d bank lines to %s (injected: missing=%v duplicated=%v wrong_amount=%v)\n",
		len(d.Events), len(d.Bank), dir, d.Injected.Missing, d.Injected.Duplicated, d.Injected.WrongAmount)
	return nil
}

func writeFile(path string, write func(*os.File) error) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func publish(ctx context.Context, addr, topic, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	lines, err := fixtures.ReadEvents(f)
	if err != nil {
		return err
	}
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := railv1.NewBrokerClient(conn)
	for i, line := range lines {
		if _, err := c.Publish(ctx, &railv1.PublishRequest{Topic: topic, Payload: line}); err != nil {
			return fmt.Errorf("publish line %d: %w", i+1, err)
		}
	}
	fmt.Printf("published %d events to %s\n", len(lines), topic)
	return nil
}

func reconcile(ctx context.Context, db, schema, bankPath string) error {
	s, err := ledger.Open(ctx, db, schema, false)
	if err != nil {
		return err
	}
	defer s.Close()
	f, err := os.Open(bankPath)
	if err != nil {
		return err
	}
	defer f.Close()
	lines, err := fixtures.ReadBankCSV(f)
	if err != nil {
		return err
	}
	r, err := s.Reconcile(ctx, lines)
	if err != nil {
		return err
	}
	r.Print(os.Stdout)
	return nil
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		// WaitForReady: wait for a broker that is still starting instead
		// of failing the first call.
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20), grpc.WaitForReady(true)))
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
