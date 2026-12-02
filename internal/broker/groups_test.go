package broker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/storage"
)

func TestConsumeAckBasics(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 3)
	msgs := consume(t, b, "t", "g", 10)
	if !slices.Equal(offsets(msgs), []uint64{0, 1, 2}) {
		t.Fatalf("offsets = %v", offsets(msgs))
	}
	for _, m := range msgs {
		if m.Attempt != 1 || len(m.Handle) != 32 {
			t.Fatalf("message %+v: want attempt 1 and a 32-hex-char handle", m)
		}
	}
	if more := consume(t, b, "t", "g", 10); len(more) != 0 {
		t.Fatalf("leased messages delivered again before expiry: %v", offsets(more))
	}
	res := ack(t, b, "t", "g", handles(msgs...)...)
	if !slices.Equal(res, []HandleResult{HandleOK, HandleOK, HandleOK}) {
		t.Fatalf("ack results = %v", res)
	}
	if s := groupStat(t, b, "t", "g"); s.Committed != 3 || s.InFlight != 0 || s.Depth != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestRedeliveryAfterLeaseExpiry(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 2)
	first := consume(t, b, "t", "g", 10)
	clk.Advance(999 * time.Millisecond)
	if got := consume(t, b, "t", "g", 10); len(got) != 0 {
		t.Fatalf("redelivered before expiry: %v", offsets(got))
	}
	clk.Advance(time.Millisecond) // exactly at the deadline: expired
	again := consume(t, b, "t", "g", 10)
	if !slices.Equal(offsets(again), []uint64{0, 1}) {
		t.Fatalf("redelivered offsets = %v", offsets(again))
	}
	for i, m := range again {
		if m.Attempt != 2 || m.Handle == first[i].Handle {
			t.Fatalf("redelivery %+v: want attempt 2 and a new handle", m)
		}
	}
}

func TestExpiredHandleRejectedBeforeRedelivery(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 1)
	m := consume(t, b, "t", "g", 1)[0]
	clk.Advance(2 * time.Second)
	if res := ack(t, b, "t", "g", m.Handle); res[0] != HandleExpired {
		t.Fatalf("ack of expired lease = %v, want expired", res[0])
	}
	if res, _ := b.Nack("t", "g", []string{m.Handle}); res[0] != HandleExpired {
		t.Fatalf("nack of expired lease = %v, want expired", res[0])
	}
	if s := groupStat(t, b, "t", "g"); s.Committed != 0 {
		t.Fatalf("expired ack advanced committed to %d", s.Committed)
	}
	// After redelivery the old handle is unknown, the new one works.
	re := consume(t, b, "t", "g", 1)[0]
	if res := ack(t, b, "t", "g", m.Handle, re.Handle); !slices.Equal(res, []HandleResult{HandleUnknown, HandleOK}) {
		t.Fatalf("results = %v, want [unknown ok]", res)
	}
}

func TestHandleScopedToTopicAndGroup(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t1", 1)
	publishN(t, b, "t2", 1)
	m := consume(t, b, "t1", "g1", 1)[0]
	consume(t, b, "t1", "g2", 1)
	consume(t, b, "t2", "g1", 1)
	for _, tc := range []struct{ topic, group string }{{"t1", "g2"}, {"t2", "g1"}, {"t1", "nogroup"}} {
		if res := ack(t, b, tc.topic, tc.group, m.Handle); res[0] != HandleUnknown {
			t.Fatalf("handle from t1/g1 acked in %s/%s: %v", tc.topic, tc.group, res[0])
		}
	}
	if res := ack(t, b, "t1", "g1", m.Handle); res[0] != HandleOK {
		t.Fatalf("handle rejected in its own group: %v", res[0])
	}
}

func TestHandleFromBeforeRestartRejected(t *testing.T) {
	dir := t.TempDir()
	opts, _ := groupOptions(t, dir)
	b := openBroker(t, opts)
	publishN(t, b, "t", 1)
	m := consume(t, b, "t", "g", 1)[0]
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	b = openBroker(t, opts)
	if res := ack(t, b, "t", "g", m.Handle); res[0] != HandleUnknown {
		t.Fatalf("pre-restart handle = %v, want unknown", res[0])
	}
	if got := consume(t, b, "t", "g", 1); len(got) != 1 || got[0].Offset != 0 || got[0].Attempt != 1 {
		t.Fatalf("after restart got %+v, want offset 0 again (attempts reset)", got)
	}
}

func TestDuplicateAndOutOfOrderAcks(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 4)
	msgs := consume(t, b, "t", "g", 4)
	tests := []struct {
		name          string
		handle        string
		want          HandleResult
		wantCommitted uint64
	}{
		{"ack 2 out of order", msgs[2].Handle, HandleOK, 0},
		{"ack 2 again", msgs[2].Handle, HandleUnknown, 0},
		{"ack 1", msgs[1].Handle, HandleOK, 0},
		{"ack 0 closes the gap", msgs[0].Handle, HandleOK, 3},
		{"ack 0 again", msgs[0].Handle, HandleUnknown, 3},
		{"garbage handle", "not-a-handle", HandleUnknown, 3},
		{"ack 3", msgs[3].Handle, HandleOK, 4},
	}
	for _, tc := range tests {
		if res := ack(t, b, "t", "g", tc.handle); res[0] != tc.want {
			t.Fatalf("%s: result %v, want %v", tc.name, res[0], tc.want)
		}
		if s := groupStat(t, b, "t", "g"); s.Committed != tc.wantCommitted {
			t.Fatalf("%s: committed %d, want %d", tc.name, s.Committed, tc.wantCommitted)
		}
	}
}

func TestNack(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 1)
	m := consume(t, b, "t", "g", 1)[0]
	if res, _ := b.Nack("t", "g", []string{m.Handle}); res[0] != HandleOK {
		t.Fatalf("nack = %v", res[0])
	}
	if res := ack(t, b, "t", "g", m.Handle); res[0] != HandleExpired {
		t.Fatalf("ack after nack = %v, want expired", res[0])
	}
	re := consume(t, b, "t", "g", 1) // no clock change needed
	if len(re) != 1 || re[0].Attempt != 2 {
		t.Fatalf("after nack got %+v, want immediate redelivery with attempt 2", re)
	}
}

// TestOneValidLeaseUnderConcurrentConsumers: many consumers race to
// consume, ack and let leases expire; every offset is held by at most one
// valid lease at a time and is eventually acked exactly once.
func TestOneValidLeaseUnderConcurrentConsumers(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	opts.MaxAttempts = 1 << 20 // abandoned messages must not be dead-lettered here
	b := openBroker(t, opts)
	const n = 300
	publishN(t, b, "t", n)
	_, g, err := b.resolve("t", "g", true)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	ackedBy := map[uint64]int{}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }); wg.Wait() }
	t.Cleanup(halt) // workers stop before the broker closes, even on failure
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				msgs, err := b.Consume(context.Background(), "t", "g", 7, time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				for j, m := range msgs {
					if (i+j)%3 == 0 {
						continue // abandon: the lease expires and someone else gets it
					}
					res, err := b.Ack("t", "g", []string{m.Handle})
					if err != nil {
						t.Error(err)
						return
					}
					if res[0] == HandleOK {
						mu.Lock()
						ackedBy[m.Offset]++
						mu.Unlock()
					}
				}
			}
		}()
	}
	// Expire leases repeatedly while consumers run.
	for i := 0; i < 200 && groupStat(t, b, "t", "g").Committed < n; i++ {
		time.Sleep(2 * time.Millisecond)
		checkOneLeasePerOffset(t, g)
		clk.Advance(1500 * time.Millisecond)
	}
	waitUntil(t, "all acked", func() bool { clk.Advance(2 * time.Second); return groupStat(t, b, "t", "g").Committed == n })
	halt()
	checkOneLeasePerOffset(t, g)
	if len(ackedBy) != n {
		t.Fatalf("%d offsets acked, want %d", len(ackedBy), n)
	}
	for off, c := range ackedBy {
		if c != 1 {
			t.Fatalf("offset %d acked OK %d times: two valid leases existed", off, c)
		}
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGroupsAreIndependent(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	b := openBroker(t, opts)
	publishN(t, b, "t", 3)
	a := consume(t, b, "t", "a", 10)
	ack(t, b, "t", "a", handles(a...)...)
	bm := consume(t, b, "t", "b", 2)
	if !slices.Equal(offsets(bm), []uint64{0, 1}) {
		t.Fatalf("group b got %v; group a's acks must not affect it", offsets(bm))
	}
	if sa, sb := groupStat(t, b, "t", "a"), groupStat(t, b, "t", "b"); sa.Committed != 3 || sb.Committed != 0 || sb.InFlight != 2 {
		t.Fatalf("stats a=%+v b=%+v", sa, sb)
	}
}

func TestConsumerLimits(t *testing.T) {
	t.Run("in-flight", func(t *testing.T) {
		opts, clk := groupOptions(t, t.TempDir())
		opts.Limits.MaxInFlight = 2
		b := openBroker(t, opts)
		publishN(t, b, "t", 5)
		first := consume(t, b, "t", "g", 10)
		if len(first) != 2 {
			t.Fatalf("got %d, want 2 (in-flight limit)", len(first))
		}
		if got := consume(t, b, "t", "g", 10); len(got) != 0 {
			t.Fatalf("delivered %v past the in-flight limit", offsets(got))
		}
		clk.Advance(2 * time.Second) // expired redeliveries still flow when full
		re := consume(t, b, "t", "g", 10)
		if !slices.Equal(offsets(re), []uint64{0, 1}) {
			t.Fatalf("redelivered %v, want [0 1]", offsets(re))
		}
		if res := ack(t, b, "t", "g", re[0].Handle); res[0] != HandleOK { // acks still work
			t.Fatalf("ack while full: %v", res[0])
		}
		if got := consume(t, b, "t", "g", 10); !slices.Equal(offsets(got), []uint64{2}) {
			t.Fatalf("after ack got %v, want [2]", offsets(got))
		}
	})
	t.Run("uncommitted window", func(t *testing.T) {
		opts, _ := groupOptions(t, t.TempDir())
		opts.Limits.MaxUncommitted = 3
		b := openBroker(t, opts)
		publishN(t, b, "t", 5)
		msgs := consume(t, b, "t", "g", 10)
		if !slices.Equal(offsets(msgs), []uint64{0, 1, 2}) {
			t.Fatalf("got %v, want [0 1 2]", offsets(msgs))
		}
		ack(t, b, "t", "g", msgs[1].Handle, msgs[2].Handle) // out of order: committed stays 0
		if got := consume(t, b, "t", "g", 10); len(got) != 0 {
			t.Fatalf("delivered %v with a full uncommitted window", offsets(got))
		}
		ack(t, b, "t", "g", msgs[0].Handle)
		if got := consume(t, b, "t", "g", 10); !slices.Equal(offsets(got), []uint64{3, 4}) {
			t.Fatalf("after window opened got %v", offsets(got))
		}
	})
	t.Run("groups per topic", func(t *testing.T) {
		opts, _ := groupOptions(t, t.TempDir())
		opts.Limits.MaxGroupsPerTopic = 1
		b := openBroker(t, opts)
		publishN(t, b, "t", 1)
		consume(t, b, "t", "g1", 1)
		if _, err := b.Consume(context.Background(), "t", "g2", 1, time.Second); !errors.Is(err, ErrResourceExhausted) {
			t.Fatalf("second group: err = %v", err)
		}
	})
	t.Run("response bytes", func(t *testing.T) {
		opts, _ := groupOptions(t, t.TempDir())
		opts.Limits.MaxReadBytes = 5
		b := openBroker(t, opts)
		mustPublish(t, b, "t", "abc")
		mustPublish(t, b, "t", "def")
		mustPublish(t, b, "t", "0123456789") // bigger than the limit alone
		if got := consume(t, b, "t", "g", 10); !slices.Equal(offsets(got), []uint64{0}) {
			t.Fatalf("got %v, want [0] (3+3 bytes > 5)", offsets(got))
		}
		consume(t, b, "t", "g", 10) // offset 1
		if got := consume(t, b, "t", "g", 10); !slices.Equal(offsets(got), []uint64{2}) {
			t.Fatalf("oversized message not delivered alone: %v", offsets(got))
		}
	})
}

func TestResumeFromCheckpointAfterRestart(t *testing.T) {
	dir := t.TempDir()
	opts, _ := groupOptions(t, dir)
	b := openBroker(t, opts)
	publishN(t, b, "t", 5)
	msgs := consume(t, b, "t", "g", 5)
	ack(t, b, "t", "g", msgs[0].Handle, msgs[1].Handle, msgs[2].Handle, msgs[4].Handle)
	if err := b.persistCheckpoints(); err != nil {
		t.Fatal(err)
	}
	if s := groupStat(t, b, "t", "g"); s.Committed != 3 || s.PersistedCommitted != 3 {
		t.Fatalf("stats before restart = %+v", s)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	b = openBroker(t, opts)
	if s := groupStat(t, b, "t", "g"); s.Committed != 3 || s.PersistedCommitted != 3 {
		t.Fatalf("stats after restart = %+v", s)
	}
	// Offset 4 was acked out of order above committed: it is redelivered.
	if got := consume(t, b, "t", "g", 10); !slices.Equal(offsets(got), []uint64{3, 4}) {
		t.Fatalf("after restart got %v, want [3 4]", offsets(got))
	}
}

func TestCheckpointWorkerAndFailure(t *testing.T) {
	opts, _ := groupOptions(t, t.TempDir())
	opts.CheckpointInterval = 5 * time.Millisecond
	var failing atomic.Bool
	failing.Store(true)
	var attempts atomic.Int64
	opts.WriteCheckpoint = func(path string, c uint64) error {
		attempts.Add(1)
		if failing.Load() {
			return errors.New("injected EIO")
		}
		return writeCheckpoint(path, c)
	}
	hooks := &countHooks{}
	opts.Hooks = hooks
	b := openBroker(t, opts)
	publishN(t, b, "t", 2)
	msgs := consume(t, b, "t", "g", 2)
	ack(t, b, "t", "g", handles(msgs...)...)

	waitUntil(t, "two failed checkpoint attempts", func() bool { return hooks.checkpointErrors.Load() >= 2 })
	if s := groupStat(t, b, "t", "g"); s.Committed != 2 || s.PersistedCommitted != 0 {
		t.Fatalf("after failures stats = %+v: persisted must not move", s)
	}
	failing.Store(false)
	waitUntil(t, "checkpoint retried", func() bool { return groupStat(t, b, "t", "g").PersistedCommitted == 2 })
	n := attempts.Load()
	time.Sleep(30 * time.Millisecond)
	if attempts.Load() != n {
		t.Fatalf("clean group written again (%d -> %d attempts)", n, attempts.Load())
	}
}

type countHooks struct {
	NopHooks
	checkpointErrors, deadLettered atomic.Int64
}

func (h *countHooks) CheckpointError(string, string) { h.checkpointErrors.Add(1) }
func (h *countHooks) DeadLettered(string, string)    { h.deadLettered.Add(1) }

func TestBadCheckpointsFailStartup(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		content []byte
		wantErr string
	}{
		{"malformed size", "g.offset", []byte("12"), "malformed checkpoint"},
		{"malformed crc", "g.offset", func() []byte { b := encodeCheckpoint(1); b[11] ^= 1; return b }(), "malformed checkpoint"},
		{"bad group name", "BAD.offset", encodeCheckpoint(0), "malformed checkpoint"},
		{"past log end", "g.offset", encodeCheckpoint(100), `group "g" on topic "t"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts, _ := groupOptions(t, dir)
			b := openBroker(t, opts)
			publishN(t, b, "t", 3)
			b.Close(context.Background())

			gdir := filepath.Join(dir, "t", "groups")
			if err := os.MkdirAll(gdir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(gdir, tc.file), tc.content, 0o644); err != nil {
				t.Fatal(err)
			}
			opts.Repair = true // even -repair must not edit checkpoints
			_, err := Open(opts)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Open err = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func readDLQ(t *testing.T, b *Broker, topic, group string) []*railv1.DeadLetter {
	t.Helper()
	recs, err := b.Read(DLQName(topic, group), 0, 100)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	var out []*railv1.DeadLetter
	for _, r := range recs {
		var d railv1.DeadLetter
		if err := proto.Unmarshal(r.Payload, &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, &d)
	}
	return out
}

func TestDeadLetterAfterMaxAttempts(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	hooks := &countHooks{}
	opts.Hooks = hooks
	b := openBroker(t, opts)
	mustPublish(t, b, "t", "poison")
	mustPublish(t, b, "t", "fine")
	for attempt := 1; attempt <= 3; attempt++ {
		msgs := consume(t, b, "t", "g", 10)
		var poison *Message
		for i := range msgs {
			if msgs[i].Offset == 0 {
				poison = &msgs[i]
			} else {
				ack(t, b, "t", "g", msgs[i].Handle)
			}
		}
		if poison == nil || poison.Attempt != attempt {
			t.Fatalf("attempt %d: poison message = %+v", attempt, poison)
		}
		if attempt%2 == 0 {
			b.Nack("t", "g", []string{poison.Handle})
		} else {
			clk.Advance(2 * time.Second)
		}
	}
	if got := consume(t, b, "t", "g", 10); len(got) != 0 {
		t.Fatalf("message delivered a 4th time: %+v", got)
	}
	dl := readDLQ(t, b, "t", "g")
	if len(dl) != 1 {
		t.Fatalf("dlq has %d records, want 1", len(dl))
	}
	d := dl[0]
	if d.GetId() != "t/g/0" || d.GetSourceTopic() != "t" || d.GetGroup() != "g" ||
		d.GetSourceOffset() != 0 || d.GetAttempts() != 3 || string(d.GetPayload()) != "poison" {
		t.Fatalf("dead letter = %v", d)
	}
	if s := groupStat(t, b, "t", "g"); s.Committed != 2 || s.InFlight != 0 {
		t.Fatalf("source group stats = %+v, want committed 2", s)
	}
	if hooks.deadLettered.Load() != 1 {
		t.Fatalf("dlq hook count = %d", hooks.deadLettered.Load())
	}
}

// TestDeadLetterDurableBeforeDone holds the DLQ fsync open (slow group
// commit) and checks the source message is not marked done until the DLQ
// record is durable.
func TestDeadLetterDurableBeforeDone(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	opts.Policy = storage.Batch
	opts.BatchInterval = 200 * time.Millisecond
	opts.MaxAttempts = 1
	b := openBroker(t, opts)
	mustPublish(t, b, "t", "poison")
	consume(t, b, "t", "g", 1)
	clk.Advance(2 * time.Second)

	done := make(chan struct{})
	go func() {
		defer close(done)
		consume(t, b, "t", "g", 1) // triggers the dead-letter write
	}()
	dlqEnd := func() uint64 {
		recs, err := b.Read(DLQName("t", "g"), 0, 10)
		if err != nil {
			return 0
		}
		return uint64(len(recs))
	}
	for {
		committed := groupStat(t, b, "t", "g").Committed
		if committed > 0 && dlqEnd() == 0 {
			t.Fatal("source marked done before its DLQ record was durable")
		}
		select {
		case <-done:
			if groupStat(t, b, "t", "g").Committed != 1 || dlqEnd() != 1 {
				t.Fatal("dead-letter did not complete")
			}
			return
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func TestInternalTopics(t *testing.T) {
	opts, clk := groupOptions(t, t.TempDir())
	opts.MaxAttempts = 1
	b := openBroker(t, opts)
	mustPublish(t, b, "t", "poison")
	consume(t, b, "t", "g", 1)
	clk.Advance(2 * time.Second)
	consume(t, b, "t", "g", 1) // dead-letters it
	dlq := DLQName("t", "g")

	if _, err := b.Publish(context.Background(), dlq, []byte("x")); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("publish to dlq: err = %v, want PermissionDenied", err)
	}
	// Clients may consume the DLQ, and its messages are never dead-lettered.
	for attempt := 1; attempt <= 5; attempt++ {
		msgs := consume(t, b, dlq, "ops", 1)
		if len(msgs) != 1 || msgs[0].Attempt != attempt {
			t.Fatalf("attempt %d on dlq: %+v", attempt, msgs)
		}
		clk.Advance(2 * time.Second)
	}
	for _, ts := range b.Stats() {
		if strings.HasPrefix(ts.Name, DLQName(dlq, "")) || strings.Count(ts.Name, "__dlq") > 1 {
			t.Fatalf("a DLQ of a DLQ was created: %s", ts.Name)
		}
	}
	if len(b.Stats()) != 2 {
		t.Fatalf("topics = %+v, want t and its dlq", b.Stats())
	}
}
