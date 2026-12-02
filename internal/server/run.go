package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"google.golang.org/grpc"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/broker"
	"github.com/prithvihouse/rail/internal/metrics"
)

// MaxMsgSize is the gRPC message limit for server and clients. It leaves
// room for a 4 MiB Read/Consume response plus framing.
const MaxMsgSize = 8 << 20

// Config configures a running broker.
type Config struct {
	// Addr is the gRPC listen address. Default 127.0.0.1:7070: Rail has no
	// auth or TLS, so it must never listen on a public interface by default.
	Addr string
	// MetricsAddr serves /metrics; "" disables it.
	MetricsAddr string
	// Pprof also serves /debug/pprof/ on the metrics address. Off by
	// default: profiles reveal internals and cost CPU while collected.
	Pprof           bool
	ShutdownTimeout time.Duration // default 10s
	Broker          broker.Options
	Logger          *slog.Logger
}

// DefaultAddr and DefaultMetricsAddr bind to loopback only.
const (
	DefaultAddr        = "127.0.0.1:7070"
	DefaultMetricsAddr = "127.0.0.1:9100"
)

// Running is a started broker with its listeners.
type Running struct {
	cfg     Config
	broker  *broker.Broker
	grpc    *grpc.Server
	lis     net.Listener
	httpSrv *http.Server
	httpLis net.Listener
	log     *slog.Logger
}

// Start opens the broker (running recovery) and starts serving.
func Start(cfg Config) (*Running, error) {
	if cfg.Addr == "" {
		cfg.Addr = DefaultAddr
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	m := metrics.New()
	cfg.Broker.Hooks = m
	cfg.Broker.Logger = cfg.Logger

	b, err := broker.Open(cfg.Broker)
	if err != nil {
		return nil, fmt.Errorf("open broker: %w", err)
	}
	r := &Running{cfg: cfg, broker: b, log: cfg.Logger}
	if err := r.listen(m); err != nil {
		b.Close(context.Background())
		return nil, err
	}
	return r, nil
}

func (r *Running) listen(m *metrics.Metrics) error {
	lis, err := net.Listen("tcp", r.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", r.cfg.Addr, err)
	}
	r.lis = lis
	r.grpc = grpc.NewServer(grpc.MaxRecvMsgSize(MaxMsgSize), grpc.MaxSendMsgSize(MaxMsgSize))
	railv1.RegisterBrokerServer(r.grpc, &handlers{b: r.broker})
	go func() {
		if err := r.grpc.Serve(lis); err != nil {
			r.log.Error("grpc serve stopped", "err", err)
		}
	}()
	r.log.Info("rail broker listening", "addr", lis.Addr().String(),
		"fsync", r.cfg.Broker.Policy.String(), "data", r.cfg.Broker.DataDir)

	if r.cfg.MetricsAddr == "" {
		return nil
	}
	hl, err := net.Listen("tcp", r.cfg.MetricsAddr)
	if err != nil {
		lis.Close()
		return fmt.Errorf("listen metrics %s: %w", r.cfg.MetricsAddr, err)
	}
	r.httpLis = hl
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	if r.cfg.Pprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	r.httpSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := r.httpSrv.Serve(hl); err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.log.Error("metrics serve stopped", "err", err)
		}
	}()
	return nil
}

// Addr is the gRPC address actually bound (useful with port 0).
func (r *Running) Addr() string { return r.lis.Addr().String() }

// MetricsAddr is the metrics address actually bound, or "".
func (r *Running) MetricsAddr() string {
	if r.httpLis == nil {
		return ""
	}
	return r.httpLis.Addr().String()
}

// Broker returns the underlying broker (for in-process tests).
func (r *Running) Broker() *broker.Broker { return r.broker }

// Shutdown stops accepting requests, flushes, resolves every waiting
// publisher within ShutdownTimeout (anything left gets Unavailable), then
// persists checkpoints, closes files and stops the listeners.
func (r *Running) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.ShutdownTimeout)
	defer cancel()
	r.log.Info("shutting down")

	r.broker.BeginShutdown() // new RPCs now fail with Unavailable
	stopped := make(chan struct{})
	go func() { r.grpc.GracefulStop(); close(stopped) }()

	err := r.broker.Close(ctx) // resolves every waiting publisher

	select {
	case <-stopped:
	case <-ctx.Done():
		r.grpc.Stop() // cut off RPCs still running at the deadline
		<-stopped
	}
	if r.httpSrv != nil {
		r.httpSrv.Close()
	}
	return err
}
