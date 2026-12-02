// Command rail is the Rail command-line client.
//
//	rail [-addr host:port] publish -topic T [message...]   (stdin if no message)
//	rail read    -topic T [-from N] [-max N]
//	rail consume -topic T -group G [-max N] [-lease 30s]
//	rail ack     -topic T -group G HANDLE...
//	rail nack    -topic T -group G HANDLE...
//	rail stats
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
)

const maxMsgSize = 8 << 20

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "rail:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	global := flag.NewFlagSet("rail", flag.ContinueOnError)
	addr := global.String("addr", "127.0.0.1:7070", "broker address")
	timeout := global.Duration("timeout", 10*time.Second, "per-request timeout")
	if err := global.Parse(args); err != nil {
		return err
	}
	if global.NArg() == 0 {
		return errors.New("usage: rail [-addr A] publish|read|consume|ack|nack|stats [flags]")
	}
	cmd, rest := global.Arg(0), global.Args()[1:]

	conn, err := grpc.NewClient(*addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgSize), grpc.MaxCallSendMsgSize(maxMsgSize)))
	if err != nil {
		return fmt.Errorf("connect %s: %w", *addr, err)
	}
	defer conn.Close()
	c := cli{client: railv1.NewBrokerClient(conn), out: stdout, in: stdin}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	switch cmd {
	case "publish":
		return c.publish(ctx, rest)
	case "read":
		return c.read(ctx, rest)
	case "consume":
		return c.consume(ctx, rest)
	case "ack", "nack":
		return c.settle(ctx, cmd, rest)
	case "stats":
		return c.stats(ctx)
	}
	return fmt.Errorf("unknown command %q", cmd)
}

type cli struct {
	client railv1.BrokerClient
	out    io.Writer
	in     io.Reader
}

func (c cli) publish(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("publish", flag.ContinueOnError)
	topic := fs.String("topic", "", "topic")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var payload []byte
	if fs.NArg() > 0 {
		payload = []byte(strings.Join(fs.Args(), " "))
	} else {
		b, err := io.ReadAll(c.in)
		if err != nil {
			return fmt.Errorf("read stdin: %w", err)
		}
		payload = b
	}
	resp, err := c.client.Publish(ctx, &railv1.PublishRequest{Topic: *topic, Payload: payload})
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	fmt.Fprintf(c.out, "offset %d\n", resp.GetOffset())
	return nil
}

func (c cli) read(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("read", flag.ContinueOnError)
	topic := fs.String("topic", "", "topic")
	from := fs.Uint64("from", 0, "first offset")
	max := fs.Uint("max", 100, "max messages")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resp, err := c.client.Read(ctx, &railv1.ReadRequest{Topic: *topic, FromOffset: *from, MaxMessages: uint32(*max)})
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	for _, r := range resp.GetRecords() {
		ts := time.Unix(0, r.GetTimestampUnixNano()).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(c.out, "%d\t%s\t%s\n", r.GetOffset(), ts, r.GetPayload())
	}
	return nil
}

func (c cli) consume(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("consume", flag.ContinueOnError)
	topic := fs.String("topic", "", "topic")
	group := fs.String("group", "", "consumer group")
	max := fs.Uint("max", 10, "max messages")
	lease := fs.Duration("lease", 30*time.Second, "lease duration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resp, err := c.client.Consume(ctx, &railv1.ConsumeRequest{
		Topic: *topic, Group: *group, MaxMessages: uint32(*max), LeaseMs: uint32(lease.Milliseconds()),
	})
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	for _, m := range resp.GetMessages() {
		fmt.Fprintf(c.out, "%d\tattempt=%d\thandle=%s\t%s\n", m.GetOffset(), m.GetAttempt(), m.GetReceiptHandle(), m.GetPayload())
	}
	return nil
}

func (c cli) settle(ctx context.Context, cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	topic := fs.String("topic", "", "topic")
	group := fs.String("group", "", "consumer group")
	if err := fs.Parse(args); err != nil {
		return err
	}
	handles := fs.Args()
	var results []railv1.HandleResult
	if cmd == "ack" {
		resp, err := c.client.Ack(ctx, &railv1.AckRequest{Topic: *topic, Group: *group, ReceiptHandles: handles})
		if err != nil {
			return fmt.Errorf("ack: %w", err)
		}
		results = resp.GetResults()
	} else {
		resp, err := c.client.Nack(ctx, &railv1.NackRequest{Topic: *topic, Group: *group, ReceiptHandles: handles})
		if err != nil {
			return fmt.Errorf("nack: %w", err)
		}
		results = resp.GetResults()
	}
	for i, r := range results {
		name := strings.ToLower(strings.TrimPrefix(r.String(), "HANDLE_RESULT_"))
		fmt.Fprintf(c.out, "%s\t%s\n", handles[i], name)
	}
	return nil
}

func (c cli) stats(ctx context.Context) error {
	resp, err := c.client.Stats(ctx, &railv1.StatsRequest{})
	if err != nil {
		return fmt.Errorf("stats: %w", err)
	}
	for _, t := range resp.GetTopics() {
		fmt.Fprintf(c.out, "topic %s\tdurable_end=%d\tfailed=%t\n", t.GetName(), t.GetDurableEnd(), t.GetFailed())
		for _, g := range t.GetGroups() {
			fmt.Fprintf(c.out, "  group %s\tcommitted=%d\tpersisted=%d\tnext=%d\tin_flight=%d\tdepth=%d\n",
				g.GetName(), g.GetCommitted(), g.GetPersistedCommitted(), g.GetNext(), g.GetInFlight(), g.GetDepth())
		}
	}
	return nil
}
