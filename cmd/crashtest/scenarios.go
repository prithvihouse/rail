package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/broker"
)

const (
	topic = "crash"
	group = "g"
)

// iteration is everything one trial needs and reports.
type iteration struct {
	raild, dir, policy, log string
	rng                     *rand.Rand

	scenario     string
	selfCrashed  bool // a failpoint fired (vs. the harness's SIGKILL)
	acked        int
	unackedKept  int
	dlqDuplicate int
	violations   []string
}

func (it *iteration) violate(format string, args ...any) {
	it.violations = append(it.violations, fmt.Sprintf(format, args...))
}

func (it *iteration) start(failpoint string) (*proc, error) {
	return startBroker(it.raild, it.dir, it.policy, failpoint, it.log)
}

// ackSet records every successful publish response.
type ackSet struct {
	mu   sync.Mutex
	recs map[uint64][32]byte
	dups []string
}

func (a *ackSet) add(off uint64, sum [32]byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if prev, ok := a.recs[off]; ok && prev != sum {
		a.dups = append(a.dups, fmt.Sprintf("offset %d acked twice with different payloads", off))
	}
	a.recs[off] = sum
}

// publishLoad runs workers that publish until their first error and
// records every success. It returns a wait function.
func publishLoad(c railv1.BrokerClient, rng *rand.Rand, workers int, acked *ackSet, limit int) func() {
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		r := rand.New(rand.NewPCG(rng.Uint64(), rng.Uint64()))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; limit == 0 || i < limit; i++ {
				payload := make([]byte, 16+r.IntN(2048))
				for j := range payload {
					payload[j] = byte(r.Uint32())
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := c.Publish(ctx, &railv1.PublishRequest{Topic: topic, Payload: payload})
				cancel()
				if err != nil {
					return // the broker died (or is dying): stop this worker
				}
				acked.add(resp.GetOffset(), sha256.Sum256(payload))
			}
		}()
	}
	return wg.Wait
}

// readAll reads every record of a topic from a running broker.
func readAll(c railv1.BrokerClient, name string) (map[uint64][32]byte, error) {
	out := map[uint64][32]byte{}
	for from := uint64(0); ; {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := c.Read(ctx, &railv1.ReadRequest{Topic: name, FromOffset: from, MaxMessages: 100})
		cancel()
		if status.Code(err) == codes.NotFound {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read %s from %d: %w", name, from, err)
		}
		if len(resp.GetRecords()) == 0 {
			return out, nil
		}
		for _, r := range resp.GetRecords() {
			if r.GetOffset() != from {
				return nil, fmt.Errorf("read %s: got offset %d, want %d", name, r.GetOffset(), from)
			}
			out[from] = sha256.Sum256(r.GetPayload())
			from++
		}
	}
}

// runPublish: publish from several goroutines, crash (SIGKILL at a random
// moment, or a storage failpoint), wait for every publisher to return,
// restart, and check every acknowledged record is present and intact.
func (it *iteration) runPublish(failpoint string) {
	b, err := it.start(failpoint)
	if err != nil {
		it.violate("start: %v", err)
		return
	}
	acked := &ackSet{recs: map[uint64][32]byte{}}
	wait := publishLoad(b.client, it.rng, 8, acked, 0)
	if failpoint == "" {
		time.Sleep(time.Duration(10+it.rng.IntN(250)) * time.Millisecond)
		b.kill()
	} else {
		it.selfCrashed = b.waitExit(3 * time.Second)
	}
	wait() // every publisher has returned: no success can be missed
	it.acked = len(acked.recs)
	for _, d := range acked.dups {
		it.violate("%s", d)
	}

	b2, err := it.start("")
	if err != nil {
		it.violate("restart after crash: %v", err)
		return
	}
	defer b2.stop()
	got, err := readAll(b2.client, topic)
	if err != nil {
		it.violate("%v", err)
		return
	}
	for off, sum := range acked.recs {
		if g, ok := got[off]; !ok {
			it.violate("acknowledged offset %d missing after restart", off)
		} else if g != sum {
			it.violate("acknowledged offset %d has different contents after restart", off)
		}
	}
	it.unackedKept = len(got) - len(acked.recs)
}

// runCheckpoint: consume and ack until the before_checkpoint_rename
// failpoint fires, then check the group resumes exactly at the committed
// offset persisted on disk and nothing below it is redelivered.
func (it *iteration) runCheckpoint() {
	b, err := it.start(fmt.Sprintf("before_checkpoint_rename:%d", 1+it.rng.IntN(3)))
	if err != nil {
		it.violate("start: %v", err)
		return
	}
	acked := &ackSet{recs: map[uint64][32]byte{}}
	publishLoad(b.client, it.rng, 8, acked, 60)() // 480 messages
	it.acked = len(acked.recs)

	var mu sync.Mutex
	ackSent := map[uint64]bool{}
	r := rand.New(rand.NewPCG(it.rng.Uint64(), it.rng.Uint64()))
	var consumer sync.WaitGroup
	consumer.Add(1)
	go func() {
		defer consumer.Done()
		for {
			msgs, err := consume(b.client, topic, 20, 50*time.Millisecond)
			if err != nil {
				return
			}
			var hs []string
			mu.Lock()
			for _, m := range msgs {
				// Skip some first attempts: they expire and come back, leaving gaps
				// meanwhile. Never skip twice, or max-attempts would dead-letter them.
				if m.GetAttempt() > 1 || r.IntN(10) > 0 {
					ackSent[m.GetOffset()] = true
					hs = append(hs, m.GetReceiptHandle())
				}
			}
			mu.Unlock()
			if len(hs) > 0 {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err = b.client.Ack(ctx, &railv1.AckRequest{Topic: topic, Group: group, ReceiptHandles: hs})
				cancel()
				if err != nil {
					return
				}
			}
			if len(msgs) == 0 {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()
	it.selfCrashed = b.waitExit(5 * time.Second)
	consumer.Wait()

	persisted, err := broker.ReadCheckpoint(filepath.Join(it.dir, topic, "groups", group+".offset"))
	if err != nil {
		persisted = 0 // no checkpoint was ever renamed into place
	}
	mu.Lock()
	for o := uint64(0); o < persisted; o++ {
		if !ackSent[o] {
			it.violate("checkpoint %d covers offset %d, which was never acked", persisted, o)
			break
		}
	}
	mu.Unlock()

	b2, err := it.start("")
	if err != nil {
		it.violate("restart after crash: %v", err)
		return
	}
	defer b2.stop()
	gs, end := groupStats(b2.client)
	if gs == nil {
		if persisted != 0 {
			it.violate("group missing after restart, checkpoint on disk is %d", persisted)
		}
	} else if gs.GetCommitted() != persisted || gs.GetPersistedCommitted() != persisted {
		it.violate("after restart committed=%d persisted=%d, checkpoint on disk is %d",
			gs.GetCommitted(), gs.GetPersistedCommitted(), persisted)
	}
	seen := map[uint64]bool{}
	for {
		msgs, err := consume(b2.client, topic, 100, time.Minute)
		if err != nil {
			it.violate("consume after restart: %v", err)
			return
		}
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			if m.GetOffset() < persisted {
				it.violate("offset %d redelivered although checkpoint is %d", m.GetOffset(), persisted)
			}
			seen[m.GetOffset()] = true
		}
	}
	for o := persisted; o < end; o++ {
		if !seen[o] {
			it.violate("offset %d (>= checkpoint %d) not redelivered after restart", o, persisted)
			break
		}
	}
}

// runDLQ: nack everything so messages are dead-lettered, crash at
// after_dlq_before_done, and check every source message is either still
// deliverable or has a DLQ record (duplicates allowed), never lost from both.
func (it *iteration) runDLQ() {
	b, err := it.start(fmt.Sprintf("after_dlq_before_done:%d", 1+it.rng.IntN(15)))
	if err != nil {
		it.violate("start: %v", err)
		return
	}
	acked := &ackSet{recs: map[uint64][32]byte{}}
	publishLoad(b.client, it.rng, 4, acked, 10)() // 40 messages
	it.acked = len(acked.recs)
	var nacker sync.WaitGroup
	nacker.Add(1)
	go func() { defer nacker.Done(); nackLoop(b.client, nil) }()
	it.selfCrashed = b.waitExit(5 * time.Second)
	nacker.Wait()

	b2, err := it.start("")
	if err != nil {
		it.violate("restart after crash: %v", err)
		return
	}
	defer b2.stop()
	gs, end := groupStats(b2.client)
	committed := uint64(0)
	if gs != nil {
		committed = gs.GetCommitted()
	}
	dlq, _, err := readDLQ(b2.client)
	if err != nil {
		it.violate("%v", err)
		return
	}
	for o := uint64(0); o < committed; o++ {
		if !dlq[o] {
			it.violate("offset %d is below committed %d but has no DLQ record: lost from both", o, committed)
		}
	}
	// Drive the group to completion: now every message must reach the DLQ.
	stop := make(chan struct{})
	go nackLoop(b2.client, stop)
	deadline := time.Now().Add(15 * time.Second)
	for {
		if gs, _ := groupStats(b2.client); gs != nil && gs.GetCommitted() == end {
			break
		}
		if time.Now().After(deadline) {
			it.violate("group did not finish dead-lettering after restart")
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	dlq, dups, err := readDLQ(b2.client)
	if err != nil {
		it.violate("%v", err)
		return
	}
	for o := uint64(0); o < end; o++ {
		if !dlq[o] {
			it.violate("offset %d never reached the DLQ", o)
		}
	}
	it.dlqDuplicate = dups
}

func nackLoop(c railv1.BrokerClient, stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		msgs, err := consume(c, topic, 10, time.Minute)
		if err != nil {
			return
		}
		if len(msgs) == 0 {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		hs := make([]string, len(msgs))
		for i, m := range msgs {
			hs[i] = m.GetReceiptHandle()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = c.Nack(ctx, &railv1.NackRequest{Topic: topic, Group: group, ReceiptHandles: hs})
		cancel()
		if err != nil {
			return
		}
	}
}

func consume(c railv1.BrokerClient, name string, max uint32, lease time.Duration) ([]*railv1.Message, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Consume(ctx, &railv1.ConsumeRequest{Topic: name, Group: group, MaxMessages: max, LeaseMs: uint32(lease.Milliseconds())})
	if err != nil {
		return nil, err
	}
	return resp.GetMessages(), nil
}

// groupStats returns the crash group's stats (nil if absent) and the topic's durable end.
func groupStats(c railv1.BrokerClient) (*railv1.GroupStats, uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.Stats(ctx, &railv1.StatsRequest{})
	if err != nil {
		return nil, 0
	}
	for _, t := range resp.GetTopics() {
		if t.GetName() != topic {
			continue
		}
		for _, g := range t.GetGroups() {
			if g.GetName() == group {
				return g, t.GetDurableEnd()
			}
		}
		return nil, t.GetDurableEnd()
	}
	return nil, 0
}

// readDLQ returns the set of source offsets in the DLQ and how many records
// were duplicates (same stable ID twice).
func readDLQ(c railv1.BrokerClient) (map[uint64]bool, int, error) {
	name := broker.DLQName(topic, group)
	out := map[uint64]bool{}
	dups := 0
	for from := uint64(0); ; {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := c.Read(ctx, &railv1.ReadRequest{Topic: name, FromOffset: from, MaxMessages: 100})
		cancel()
		if status.Code(err) == codes.NotFound {
			return out, 0, nil
		}
		if err != nil {
			return nil, 0, fmt.Errorf("read dlq: %w", err)
		}
		if len(resp.GetRecords()) == 0 {
			return out, dups, nil
		}
		for _, r := range resp.GetRecords() {
			var d railv1.DeadLetter
			if err := proto.Unmarshal(r.GetPayload(), &d); err != nil {
				return nil, 0, fmt.Errorf("dlq offset %d: %w", r.GetOffset(), err)
			}
			if d.GetId() != broker.DeadLetterID(topic, group, d.GetSourceOffset()) {
				return nil, 0, fmt.Errorf("dlq offset %d: bad id %q", r.GetOffset(), d.GetId())
			}
			if out[d.GetSourceOffset()] {
				dups++
			}
			out[d.GetSourceOffset()] = true
			from = r.GetOffset() + 1
		}
	}
}
