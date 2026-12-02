// Command ledgercrash kills the ledger consumer over and over while payment
// events flow through Rail, then checks that every valid event was posted
// exactly once and the books balance.
//
// Each trial starts `ledger consume` (built with -tags failpoints) and
// either lets the after_commit_before_ack failpoint kill it (the worst
// moment: the transaction committed but Rail never got the ack) or
// SIGKILLs it at a random moment. These are process-crash trials.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/fixtures"
)

type config struct {
	raild, ledger, db string
	iters             int
	seed              uint64
	work              string
}

func main() {
	var c config
	flag.StringVar(&c.raild, "raild", "bin/raild", "raild binary")
	flag.StringVar(&c.ledger, "ledger", "bin/ledger-fp", "ledger binary built with -tags failpoints")
	flag.StringVar(&c.db, "db", envOr("LEDGER_DATABASE_URL", "postgres://rail:rail@127.0.0.1:55432/ledger?sslmode=disable"), "PostgreSQL URL")
	flag.IntVar(&c.iters, "iter", 200, "consumer kills")
	flag.Uint64Var(&c.seed, "seed", 1, "random seed")
	flag.StringVar(&c.work, "workdir", "", "work directory (default: new temp dir)")
	flag.Parse()
	if c.work == "" {
		c.work, _ = os.MkdirTemp("", "rail-ledgercrash-")
	}
	fmt.Printf("ledger crashtest: seed=%d iter=%d workdir=%s\n", c.seed, c.iters, c.work)
	fmt.Println("NOTE: process-crash trials (SIGKILL / exit 137 of the consumer).")
	violations, err := run(c)
	if err != nil {
		fmt.Println("ERROR:", err)
		violations = append(violations, err.Error())
	}
	fmt.Printf("reproduce: %s -seed %d -iter %d\n", os.Args[0], c.seed, c.iters)
	if len(violations) > 0 {
		for _, v := range violations {
			fmt.Println("VIOLATION:", v)
		}
		fmt.Println("RESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS (no violations)")
}

func run(c config) ([]string, error) {
	rng := rand.New(rand.NewPCG(c.seed, 0xc4a5))
	data := fixtures.Generate(fixtures.Config{Seed: c.seed})
	payloads := withDuplicates(data.Events, rng)
	schema := fmt.Sprintf("crash_%d", c.seed)

	addr, stopRail, err := startRail(c)
	if err != nil {
		return nil, err
	}
	defer stopRail()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := railv1.NewBrokerClient(conn)
	if out, err := exec.Command(c.ledger, "migrate", "-db", c.db, "-schema", schema, "-fresh").CombinedOutput(); err != nil {
		return nil, fmt.Errorf("migrate: %v: %s", err, out)
	}

	selfCrashed := 0
	for i := 0; i < c.iters; i++ {
		chunk := payloads[i*len(payloads)/c.iters : (i+1)*len(payloads)/c.iters]
		published := make(chan error, 1)
		go func() { published <- publish(client, chunk) }() // events flow during the trial
		failpoint := ""
		if rng.IntN(2) == 0 {
			failpoint = fmt.Sprintf("after_commit_before_ack:%d", 1+rng.IntN(3))
		}
		if trial(c, addr, schema, failpoint, time.Duration(20+rng.IntN(300))*time.Millisecond) {
			selfCrashed++
		}
		if err := <-published; err != nil {
			return nil, err
		}
		if (i+1)%50 == 0 {
			fmt.Printf("  %d/%d consumer kills done\n", i+1, c.iters)
		}
	}
	if err := drain(c, addr, schema, client); err != nil {
		return nil, err
	}
	fmt.Printf("events: %d generated, %d published (%d duplicate publishes), consumer kills: %d (%d by failpoint after_commit_before_ack, %d by SIGKILL)\n",
		len(data.Events), len(payloads), len(payloads)-len(data.Events), c.iters, selfCrashed, c.iters-selfCrashed)
	return verify(c.db, schema, data.Events)
}

// withDuplicates returns the event payloads, publishing ~5% twice the way
// a retrying producer would.
func withDuplicates(events []fixtures.Event, rng *rand.Rand) [][]byte {
	var out [][]byte
	for _, e := range events {
		b, _ := json.Marshal(e)
		out = append(out, b)
		if rng.IntN(20) == 0 {
			out = append(out, b)
		}
	}
	return out
}

func publish(c railv1.BrokerClient, payloads [][]byte) error {
	for _, p := range payloads {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "payments", Payload: p})
		cancel()
		if err != nil {
			return fmt.Errorf("publish: %w", err)
		}
	}
	return nil
}

// trial runs the consumer once and kills it. It reports whether the
// failpoint killed it (rather than our SIGKILL).
func trial(c config, addr, schema, failpoint string, killAfter time.Duration) bool {
	cmd := consumerCmd(c, addr, schema, "0")
	cmd.Env = append(os.Environ(), "LEDGER_FAILPOINT="+failpoint)
	if err := cmd.Start(); err != nil {
		return false
	}
	exited := make(chan struct{})
	go func() { cmd.Wait(); close(exited) }()
	limit := killAfter
	if failpoint != "" {
		limit = 3 * time.Second
	}
	select {
	case <-exited:
		return true
	case <-time.After(limit):
		cmd.Process.Signal(syscall.SIGKILL)
		<-exited
		return false
	}
}

func consumerCmd(c config, addr, schema, idle string) *exec.Cmd {
	cmd := exec.Command(c.ledger, "consume", "-addr", addr, "-db", c.db, "-schema", schema,
		"-lease", "300ms", "-batch", "20", "-idle-exit", idle)
	logf, _ := os.OpenFile(filepath.Join(c.work, "consumer.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	cmd.Stdout, cmd.Stderr = logf, logf
	return cmd
}

// drain runs the consumer without failpoints until the group has every
// published event done.
func drain(c config, addr, schema string, client railv1.BrokerClient) error {
	for attempt := 0; attempt < 10; attempt++ {
		if err := consumerCmd(c, addr, schema, "2s").Run(); err != nil {
			return fmt.Errorf("drain consumer: %v (see consumer.log)", err)
		}
		resp, err := client.Stats(context.Background(), &railv1.StatsRequest{})
		if err != nil {
			return err
		}
		for _, t := range resp.GetTopics() {
			for _, g := range t.GetGroups() {
				if t.GetName() == "payments" && g.GetName() == "ledger" && g.GetCommitted() == t.GetDurableEnd() {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("consumer never caught up")
}

// verify checks the database against the generated events: every event
// processed once, one journal entry per money-moving event, the expected
// totals per account, and zero trial balance.
func verify(dbURL, schema string, events []fixtures.Event) ([]string, error) {
	ctx := context.Background()
	cfg, err := pgx.ParseConfig(dbURL)
	if err != nil {
		return nil, err
	}
	cfg.RuntimeParams["search_path"] = schema
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer db.Close(ctx)

	var v []string
	wantProcessed, wantEntries := map[string]bool{}, map[string]bool{}
	wantTotals := map[string][2]int64{}
	for _, e := range events {
		wantProcessed[e.EventID] = true
		for _, l := range expectedLegs(e) {
			wantEntries[e.EventID] = true
			t := wantTotals[l.account]
			if l.debit {
				t[0] += l.amount
			} else {
				t[1] += l.amount
			}
			wantTotals[l.account] = t
		}
	}
	v = append(v, compareSet(ctx, db, "processed_events", "SELECT event_id FROM processed_events", wantProcessed)...)
	v = append(v, compareSet(ctx, db, "journal_entries", "SELECT event_id FROM journal_entries", wantEntries)...)

	rows, err := db.Query(ctx, `SELECT account,
		coalesce(sum(amount_cents) FILTER (WHERE side='debit'),0),
		coalesce(sum(amount_cents) FILTER (WHERE side='credit'),0) FROM postings GROUP BY account`)
	if err != nil {
		return nil, err
	}
	gotTotals := map[string][2]int64{}
	var debits, credits int64
	for rows.Next() {
		var a string
		var d, c int64
		rows.Scan(&a, &d, &c)
		gotTotals[a] = [2]int64{d, c}
		debits += d
		credits += c
	}
	rows.Close()
	for a, want := range wantTotals {
		if gotTotals[a] != want {
			v = append(v, fmt.Sprintf("account %s: debits/credits %v, want %v", a, gotTotals[a], want))
		}
	}
	if debits != credits {
		v = append(v, fmt.Sprintf("trial balance off: debits %d credits %d", debits, credits))
	}
	fmt.Printf("verified: %d events processed, %d journal entries, %d accounts, trial balance debits=%d credits=%d\n",
		len(wantProcessed), len(wantEntries), len(wantTotals), debits, credits)
	return v, nil
}

type leg struct {
	account string
	debit   bool
	amount  int64
}

// expectedLegs is an independent re-statement of the posting rules, so
// the harness doesn't trust the code it is testing.
func expectedLegs(e fixtures.Event) []leg {
	m := "merchant_payable:" + e.MerchantID
	var legs []leg
	switch e.Type {
	case fixtures.Captured:
		legs = []leg{{"receivable", true, e.Amount}, {m, false, e.Amount - e.Fee}, {"fee_revenue", false, e.Fee}}
	case fixtures.Settlement:
		legs = []leg{{"cash", true, e.Amount}, {"receivable", false, e.Amount}}
	case fixtures.Refund, fixtures.Payout:
		legs = []leg{{m, true, e.Amount}, {"cash", false, e.Amount}}
	}
	out := legs[:0]
	for _, l := range legs {
		if l.amount > 0 {
			out = append(out, l)
		}
	}
	return out
}

func compareSet(ctx context.Context, db *pgx.Conn, what, sql string, want map[string]bool) []string {
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return []string{err.Error()}
	}
	defer rows.Close()
	got := map[string]int{}
	for rows.Next() {
		var id string
		rows.Scan(&id)
		got[id]++
	}
	var v []string
	for id, n := range got {
		if n > 1 {
			v = append(v, fmt.Sprintf("%s: %s appears %d times", what, id, n))
		}
		if !want[id] {
			v = append(v, fmt.Sprintf("%s: unexpected %s", what, id))
		}
	}
	var missing []string
	for id := range want {
		if got[id] == 0 {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)
	for _, id := range missing {
		v = append(v, fmt.Sprintf("%s: missing %s", what, id))
	}
	return v
}

func startRail(c config) (string, func(), error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	addr := l.Addr().String()
	l.Close()
	logf, _ := os.Create(filepath.Join(c.work, "raild.log"))
	// A huge max-attempts: repeated consumer kills expire leases again and
	// again, and valid events must not be dead-lettered for that.
	cmd := exec.Command(c.raild, "-data", filepath.Join(c.work, "data"), "-addr", addr, "-metrics-addr", "",
		"-fsync", "batch", "-min-free-bytes", "0", "-max-attempts", "1000000")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	stop := func() { cmd.Process.Signal(syscall.SIGTERM); cmd.Wait() }
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		stop()
		return "", nil, err
	}
	defer conn.Close()
	client := railv1.NewBrokerClient(conn)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err = client.Stats(ctx, &railv1.StatsRequest{})
		cancel()
		if err == nil {
			return addr, stop, nil
		}
	}
	stop()
	return "", nil, fmt.Errorf("raild not ready: %v", err)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
