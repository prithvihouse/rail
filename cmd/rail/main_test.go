package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/prithvihouse/rail/internal/server/servertest"
)

func TestPublishThenReadEndToEnd(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	cli := func(stdin string, args ...string) string {
		t.Helper()
		var out bytes.Buffer
		all := append([]string{"-addr", r.Addr()}, args...)
		if err := run(context.Background(), all, strings.NewReader(stdin), &out); err != nil {
			t.Fatalf("rail %v: %v", args, err)
		}
		return out.String()
	}
	if got := cli("", "publish", "-topic", "orders", "hello", "world"); got != "offset 0\n" {
		t.Fatalf("publish output %q", got)
	}
	if got := cli("from stdin", "publish", "-topic", "orders"); got != "offset 1\n" {
		t.Fatalf("publish from stdin output %q", got)
	}
	got := cli("", "read", "-topic", "orders")
	lines := strings.Split(strings.TrimSpace(got), "\n")
	if len(lines) != 2 || !strings.HasSuffix(lines[0], "\thello world") || !strings.HasSuffix(lines[1], "\tfrom stdin") {
		t.Fatalf("read output %q", got)
	}
	if got := cli("", "stats"); !strings.Contains(got, "topic orders\tdurable_end=2") {
		t.Fatalf("stats output %q", got)
	}

	consumed := strings.Split(strings.TrimSpace(cli("", "consume", "-topic", "orders", "-group", "g", "-max", "1")), "\t")
	if len(consumed) != 4 || consumed[0] != "0" || !strings.HasPrefix(consumed[2], "handle=") {
		t.Fatalf("consume output %q", consumed)
	}
	handle := strings.TrimPrefix(consumed[2], "handle=")
	if got := cli("", "ack", "-topic", "orders", "-group", "g", handle); got != handle+"\tok\n" {
		t.Fatalf("ack output %q", got)
	}
	if got := cli("", "ack", "-topic", "orders", "-group", "g", handle); got != handle+"\tunknown\n" {
		t.Fatalf("second ack output %q", got)
	}
}

func TestCLIErrors(t *testing.T) {
	r := servertest.Start(t, t.TempDir(), nil)
	var out bytes.Buffer
	err := run(context.Background(), []string{"-addr", r.Addr(), "read", "-topic", "missing"}, nil, &out)
	if err == nil || !strings.Contains(err.Error(), "NotFound") {
		t.Fatalf("err = %v, want NotFound", err)
	}
	if err := run(context.Background(), []string{"-addr", r.Addr(), "bogus"}, nil, &out); err == nil {
		t.Fatal("unknown command accepted")
	}
}
