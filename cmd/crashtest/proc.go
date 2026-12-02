package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
)

// proc is one raild process started by the harness.
type proc struct {
	cmd    *exec.Cmd
	exited chan struct{}
	conn   *grpc.ClientConn
	client railv1.BrokerClient
}

// startBroker runs raild on a free loopback port and waits until it
// answers Stats. failpoint may be empty.
func startBroker(raild, dataDir, policy, failpoint, logPath string) (*proc, error) {
	addr, err := freeAddr()
	if err != nil {
		return nil, err
	}
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	defer logf.Close() // the child keeps its own descriptor
	cmd := exec.Command(raild,
		"-data", dataDir, "-addr", addr, "-metrics-addr", "",
		"-fsync", policy, "-batch-interval", "2ms",
		"-min-free-bytes", "0", "-checkpoint-interval", "10ms", "-max-attempts", "2")
	cmd.Env = append(os.Environ(), "RAIL_FAILPOINT="+failpoint)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start raild: %w", err)
	}
	b := &proc{cmd: cmd, exited: make(chan struct{})}
	go func() { cmd.Wait(); close(b.exited) }()

	// The default reconnect backoff starts at 1s, which would dominate a
	// trial whenever the first dial beats raild's listener.
	b.conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 10 * time.Millisecond, Multiplier: 1.5, MaxDelay: 100 * time.Millisecond},
			MinConnectTimeout: time.Second,
		}))
	if err != nil {
		b.kill()
		return nil, err
	}
	b.client = railv1.NewBrokerClient(b.conn)
	if err := b.waitReady(10 * time.Second); err != nil {
		b.kill()
		return nil, err
	}
	return b, nil
}

func (b *proc) waitReady(limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		select {
		case <-b.exited:
			return errors.New("raild exited during startup (see its log)")
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_, err := b.client.Stats(ctx, &railv1.StatsRequest{})
		cancel()
		if err == nil {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return errors.New("raild not ready in time")
}

// kill sends SIGKILL and waits for the process to be gone.
func (b *proc) kill() {
	b.cmd.Process.Signal(syscall.SIGKILL)
	<-b.exited
	if b.conn != nil {
		b.conn.Close()
	}
}

// stop shuts raild down gracefully.
func (b *proc) stop() {
	b.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-b.exited:
	case <-time.After(20 * time.Second):
		b.kill()
	}
	b.conn.Close()
}

// waitExit waits for the process to die by itself (a failpoint) for up to
// limit, then SIGKILLs it. It reports whether the process died by itself.
func (b *proc) waitExit(limit time.Duration) bool {
	select {
	case <-b.exited:
		b.conn.Close()
		return true
	case <-time.After(limit):
		b.kill()
		return false
	}
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}
