package ledger

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// testStore opens a fresh schema in the test database and drops it after
// the test. It skips the test if LEDGER_TEST_DATABASE_URL is unset.
func testStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("LEDGER_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("LEDGER_TEST_DATABASE_URL not set")
	}
	var b [6]byte
	rand.Read(b[:])
	schema := "t_" + hex.EncodeToString(b[:])
	ctx := context.Background()
	s, err := Open(ctx, url, schema, true)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		s.DB.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		s.Close()
	})
	return s
}

func count(t *testing.T, s *Store, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := s.DB.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

var (
	raildOnce sync.Once
	raildBin  string
	raildErr  error
)

// startRail builds (once) and runs the real raild binary, so these tests
// talk to Rail exactly as the ledger does in production: over gRPC.
func startRail(t *testing.T) railv1.BrokerClient {
	t.Helper()
	raildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "ledger-test-raild-")
		if err != nil {
			raildErr = err
			return
		}
		raildBin = filepath.Join(dir, "raild")
		// Build inside the core module (found through the replace
		// directive) so the broker's dependencies never enter this module.
		root, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/prithvihouse/rail").Output()
		if err != nil {
			raildErr = err
			return
		}
		build := exec.Command("go", "build", "-o", raildBin, "./cmd/raild")
		build.Dir = strings.TrimSpace(string(root))
		out, err := build.CombinedOutput()
		if err != nil {
			raildErr = err
			t.Logf("go build raild: %s", out)
		}
	})
	if raildErr != nil {
		t.Fatalf("build raild: %v", raildErr)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(raildBin, "-data", t.TempDir(), "-addr", addr, "-metrics-addr", "",
		"-fsync", "batch", "-min-free-bytes", "0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Signal(syscall.SIGTERM); cmd.Wait() })
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := railv1.NewBrokerClient(conn)
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := c.Stats(ctx, &railv1.StatsRequest{})
		cancel()
		if err == nil {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatalf("raild not ready: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
