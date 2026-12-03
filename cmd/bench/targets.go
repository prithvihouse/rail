package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
)

// railClient talks to a raild process the bench started.
type railClient struct {
	cmd  *exec.Cmd
	dir  string
	conn *grpc.ClientConn
	c    railv1.BrokerClient
}

const benchTopic, benchGroup = "bench", "bench"

func startRail(raild, policy, addr string, extra ...string) (*railClient, error) {
	dir, err := os.MkdirTemp("", "rail-bench-")
	if err != nil {
		return nil, err
	}
	args := append([]string{"-data", dir, "-addr", addr, "-metrics-addr", "", "-fsync", policy, "-min-free-bytes", "0"}, extra...)
	cmd := exec.Command(raild, args...)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20), grpc.WaitForReady(true)))
	if err != nil {
		return nil, err
	}
	r := &railClient{cmd: cmd, dir: dir, conn: conn, c: railv1.NewBrokerClient(conn)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := r.c.Stats(ctx, &railv1.StatsRequest{}); err != nil {
		r.Close()
		return nil, fmt.Errorf("raild not ready: %w", err)
	}
	return r, nil
}

func (r *railClient) Publish(ctx context.Context, p []byte) error {
	_, err := r.c.Publish(ctx, &railv1.PublishRequest{Topic: benchTopic, Payload: p})
	return err
}

func (r *railClient) Consume(ctx context.Context, _ int) ([][]byte, func(context.Context) error, error) {
	resp, err := r.c.Consume(ctx, &railv1.ConsumeRequest{Topic: benchTopic, Group: benchGroup, MaxMessages: 100, LeaseMs: 30_000})
	if err != nil {
		if status.Code(err) == codes.NotFound { // nothing published yet
			time.Sleep(time.Millisecond)
			return nil, noAck, nil
		}
		return nil, nil, err
	}
	msgs := resp.GetMessages()
	if len(msgs) == 0 {
		time.Sleep(time.Millisecond) // Rail has no long polling: back off briefly
		return nil, noAck, nil
	}
	out := make([][]byte, len(msgs))
	handles := make([]string, len(msgs))
	for i, m := range msgs {
		out[i], handles[i] = m.GetPayload(), m.GetReceiptHandle()
	}
	return out, func(ctx context.Context) error {
		_, err := r.c.Ack(ctx, &railv1.AckRequest{Topic: benchTopic, Group: benchGroup, ReceiptHandles: handles})
		return err
	}, nil
}

func (r *railClient) Close() {
	r.cmd.Process.Signal(syscall.SIGTERM)
	r.cmd.Wait()
	r.conn.Close()
	os.RemoveAll(r.dir)
}

func noAck(context.Context) error { return nil }

// redisClient uses Redis Streams: XADD / XREADGROUP / XACK.
type redisClient struct {
	r *redis.Client
	// maxLen > 0 trims the stream approximately (XADD MAXLEN ~ n), because
	// Redis keeps the whole stream in memory and a long fast run can exhaust
	// it. 0 keeps everything, like Rail.
	maxLen int64
}

const stream = "bench"

// redisModes are the persistence settings compared against Rail.
var redisModes = map[string][]string{
	"aof-always":   {"appendonly", "yes", "appendfsync", "always", "save", ""},
	"aof-everysec": {"appendonly", "yes", "appendfsync", "everysec", "save", ""},
	"off":          {"appendonly", "no", "save", ""},
}

func startRedis(addr, mode string, maxLen int64) (*redisClient, error) {
	r := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 256})
	ctx := context.Background()
	if err := r.FlushAll(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis flushall: %w", err)
	}
	set, ok := redisModes[mode]
	if !ok {
		return nil, fmt.Errorf("unknown redis mode %q", mode)
	}
	if err := r.ConfigSet(ctx, set[0], set[1]).Err(); err != nil {
		return nil, err
	}
	for i := 2; i < len(set); i += 2 {
		if err := r.ConfigSet(ctx, set[i], set[i+1]).Err(); err != nil {
			return nil, err
		}
	}
	// Wait for an AOF rewrite triggered by enabling appendonly to finish.
	for i := 0; i < 100; i++ {
		info, _ := r.Info(ctx, "persistence").Result()
		if !strings.Contains(info, "aof_rewrite_in_progress:1") {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := r.XGroupCreateMkStream(ctx, stream, benchGroup, "$").Err(); err != nil {
		return nil, err
	}
	return &redisClient{r: r, maxLen: maxLen}, nil
}

func (c *redisClient) Publish(ctx context.Context, p []byte) error {
	return c.r.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: []any{"p", p}, MaxLen: c.maxLen, Approx: c.maxLen > 0}).Err()
}

func (c *redisClient) Consume(ctx context.Context, consumer int) ([][]byte, func(context.Context) error, error) {
	res, err := c.r.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: benchGroup, Consumer: fmt.Sprint("c", consumer), Streams: []string{stream, ">"},
		Count: 100, Block: 100 * time.Millisecond,
	}).Result()
	if err == redis.Nil {
		return nil, noAck, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var out [][]byte
	var ids []string
	for _, s := range res {
		for _, m := range s.Messages {
			v, _ := m.Values["p"].(string)
			out = append(out, []byte(v))
			ids = append(ids, m.ID)
		}
	}
	return out, func(ctx context.Context) error {
		if len(ids) == 0 {
			return nil
		}
		return c.r.XAck(ctx, stream, benchGroup, ids...).Err()
	}, nil
}

func (c *redisClient) Close() { c.r.Close() }

func redisVersion(addr string) string {
	r := redis.NewClient(&redis.Options{Addr: addr})
	defer r.Close()
	info, err := r.Info(context.Background(), "server").Result()
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(line, "redis_version:"); ok {
			return strings.TrimSpace(v)
		}
	}
	return "unknown"
}
