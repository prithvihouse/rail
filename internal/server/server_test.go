package server_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/broker"
	"github.com/prithvihouse/rail/internal/server"
	"github.com/prithvihouse/rail/internal/server/servertest"
	"github.com/prithvihouse/rail/internal/storage"
)

func TestPublishReadOverGRPC(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	c := servertest.Dial(t, r.Addr())
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		resp, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "orders", Payload: []byte(fmt.Sprint("m", i))})
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetOffset() != uint64(i) {
			t.Fatalf("offset = %d, want %d", resp.GetOffset(), i)
		}
	}
	resp, err := c.Read(ctx, &railv1.ReadRequest{Topic: "orders", FromOffset: 1, MaxMessages: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetRecords()) != 2 || string(resp.GetRecords()[1].GetPayload()) != "m2" {
		t.Fatalf("read = %v", resp.GetRecords())
	}
	stats, err := c.Stats(ctx, &railv1.StatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.GetTopics()) != 1 || stats.GetTopics()[0].GetDurableEnd() != 3 {
		t.Fatalf("stats = %v", stats)
	}
}

func TestStatusCodes(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	c := servertest.Dial(t, r.Addr())
	ctx := context.Background()
	tests := []struct {
		name string
		call func() error
		want codes.Code
	}{
		{"invalid topic", func() error {
			_, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "BAD", Payload: []byte("x")})
			return err
		}, codes.InvalidArgument},
		{"internal topic", func() error {
			_, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "__dlq.a~b", Payload: []byte("x")})
			return err
		}, codes.PermissionDenied},
		{"too large", func() error {
			_, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "t", Payload: make([]byte, storage.MaxPayload+1)})
			return err
		}, codes.ResourceExhausted},
		{"unknown topic", func() error {
			_, err := c.Read(ctx, &railv1.ReadRequest{Topic: "nope"})
			return err
		}, codes.NotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.Code(tc.call()); got != tc.want {
				t.Fatalf("code = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDefaultsBindLoopback(t *testing.T) {
	for _, a := range []string{server.DefaultAddr, server.DefaultMetricsAddr} {
		if !strings.HasPrefix(a, "127.0.0.1:") {
			t.Fatalf("default address %q is not loopback", a)
		}
	}
}

func TestMetricsEndpoint(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	c := servertest.Dial(t, r.Addr())
	if _, err := c.Publish(context.Background(), &railv1.PublishRequest{Topic: "orders", Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get("http://" + r.MetricsAddr() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		`rail_published_total{topic="orders"} 1`,
		"rail_fsync_duration_seconds_bucket",
		"rail_publish_latency_seconds_bucket",
		"rail_group_commit_batch_size_bucket",
	} {
		if !bytes.Contains(body, []byte(want)) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

// TestShutdownDuringConcurrentPublishes: every publisher gets an answer
// (success or Unavailable) and every success survives a restart.
func TestShutdownDuringConcurrentPublishes(t *testing.T) {
	for _, policy := range []storage.Policy{storage.Always, storage.Batch} {
		t.Run(policy.String(), func(t *testing.T) {
			dir := t.TempDir()
			r := servertest.Start(t, dir, func(c *server.Config) {
				c.Broker.Policy = policy
				c.ShutdownTimeout = 5 * time.Second
			})
			c := servertest.Dial(t, r.Addr())

			var mu sync.Mutex
			acked := map[uint64]string{}
			var wg sync.WaitGroup
			for w := 0; w < 16; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; ; i++ {
						p := fmt.Sprintf("w%d-%d", w, i)
						ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						resp, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "t", Payload: []byte(p)})
						cancel()
						if err != nil {
							if code := status.Code(err); code != codes.Unavailable {
								t.Errorf("publish error code %v (%v), want Unavailable", code, err)
							}
							return
						}
						mu.Lock()
						acked[resp.GetOffset()] = p
						mu.Unlock()
					}
				}()
			}
			time.Sleep(200 * time.Millisecond)
			done := make(chan error, 1)
			go func() { done <- r.Shutdown() }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("shutdown: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("shutdown did not finish")
			}
			wg.Wait() // every publisher returned

			if len(acked) == 0 {
				t.Fatal("no publish succeeded before shutdown")
			}
			b, err := broker.Open(broker.Options{DataDir: dir, Policy: policy, Limits: broker.DefaultLimits()})
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close(context.Background())
			for off, p := range acked {
				recs, err := b.Read("t", off, 1)
				if err != nil || len(recs) != 1 || string(recs[0].Payload) != p {
					t.Fatalf("acked offset %d (%q) missing after restart: %v %v", off, p, recs, err)
				}
			}
		})
	}
}

func TestConsumeAckNackOverGRPC(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	c := servertest.Dial(t, r.Addr())
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := c.Publish(ctx, &railv1.PublishRequest{Topic: "t", Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := c.Consume(ctx, &railv1.ConsumeRequest{Topic: "t", Group: "g", MaxMessages: 10, LeaseMs: 60_000})
	if err != nil {
		t.Fatal(err)
	}
	msgs := resp.GetMessages()
	if len(msgs) != 2 || msgs[0].GetAttempt() != 1 {
		t.Fatalf("consume = %v", msgs)
	}
	ackResp, err := c.Ack(ctx, &railv1.AckRequest{Topic: "t", Group: "g",
		ReceiptHandles: []string{msgs[0].GetReceiptHandle(), "bogus"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []railv1.HandleResult{railv1.HandleResult_HANDLE_RESULT_OK, railv1.HandleResult_HANDLE_RESULT_UNKNOWN}
	if got := ackResp.GetResults(); len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("ack results = %v", got)
	}
	nackResp, err := c.Nack(ctx, &railv1.NackRequest{Topic: "t", Group: "g", ReceiptHandles: []string{msgs[1].GetReceiptHandle()}})
	if err != nil || nackResp.GetResults()[0] != railv1.HandleResult_HANDLE_RESULT_OK {
		t.Fatalf("nack = %v, %v", nackResp, err)
	}
	again, err := c.Consume(ctx, &railv1.ConsumeRequest{Topic: "t", Group: "g"})
	if err != nil || len(again.GetMessages()) != 1 || again.GetMessages()[0].GetAttempt() != 2 {
		t.Fatalf("after nack = %v, %v", again, err)
	}

	for _, tc := range []struct {
		req  *railv1.ConsumeRequest
		want codes.Code
	}{
		{&railv1.ConsumeRequest{Topic: "missing", Group: "g"}, codes.NotFound},
		{&railv1.ConsumeRequest{Topic: "t", Group: "Bad Group"}, codes.InvalidArgument},
	} {
		if _, err := c.Consume(ctx, tc.req); status.Code(err) != tc.want {
			t.Fatalf("consume %v: code %v, want %v", tc.req, status.Code(err), tc.want)
		}
	}
}
