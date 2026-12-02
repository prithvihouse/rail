package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

// lease is one delivered-but-not-done message.
type lease struct {
	attempt  int
	deadline time.Time
	handle   string
	// dying is set while the message is being written to the DLQ. Its handle
	// is already gone, so nobody can ack it, and Consume skips it.
	dying bool
}

// group is one consumer group's progress through one topic. Everything is
// guarded by mu. Offsets below committed are done; offsets in acked are done
// out of order; offsets in inFlight are leased; offsets >= next were never
// delivered to this group.
type group struct {
	name string

	mu        sync.Mutex
	committed uint64
	next      uint64
	inFlight  map[uint64]*lease
	handles   map[string]uint64 // receipt handle -> offset
	acked     map[uint64]struct{}
	persisted uint64 // committed value last written to the checkpoint file
}

func newGroup(name string, committed uint64) *group {
	return &group{
		name: name, committed: committed, next: committed, persisted: committed,
		inFlight: map[uint64]*lease{}, handles: map[string]uint64{}, acked: map[uint64]struct{}{},
	}
}

// Message is one leased message returned by Consume.
type Message struct {
	Offset    uint64
	Timestamp int64
	Attempt   int
	Handle    string
	Payload   []byte
}

// HandleResult is the outcome of acking or nacking one receipt handle.
type HandleResult int

const (
	HandleOK      HandleResult = iota + 1
	HandleExpired              // the lease ran out; the message will be (or was) redelivered
	HandleUnknown              // never issued here, already used, replaced, or from before a restart
)

// GroupStats is a snapshot of one consumer group.
type GroupStats struct {
	Name               string
	Committed          uint64
	PersistedCommitted uint64
	InFlight           int
	Depth              uint64 // durable messages not yet done
	Next               uint64
}

// getGroup returns the named group, creating it (subject to the group
// limit) if create is set. It returns nil, nil if the group doesn't exist
// and create is false.
func (b *Broker) getGroup(t *topic, name string, create bool) (*group, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[name]; ok || !create {
		return g, nil
	}
	if len(t.groups) >= b.opts.Limits.MaxGroupsPerTopic {
		return nil, fmt.Errorf("%w: group limit %d reached on topic %q",
			ErrResourceExhausted, b.opts.Limits.MaxGroupsPerTopic, t.name)
	}
	g := newGroup(name, 0)
	t.groups[name] = g
	return g, nil
}

// resolve validates names and finds the topic and (optionally created) group.
func (b *Broker) resolve(topicName, groupName string, create bool) (*topic, *group, error) {
	if b.closing.Load() {
		return nil, nil, fmt.Errorf("%w: shutting down", ErrUnavailable)
	}
	internal, err := validateTopic(topicName)
	if err != nil {
		return nil, nil, err
	}
	if err := ValidatePublicName("group", groupName); err != nil {
		return nil, nil, err
	}
	t, err := b.getTopic(topicName, internal, false)
	if err != nil {
		return nil, nil, err
	}
	g, err := b.getGroup(t, groupName, create)
	return t, g, err
}

// Consume leases up to max messages to a consumer: first expired leases
// (lowest offset first), then messages never delivered to this group.
// Expired messages that reached MaxAttempts are moved to the DLQ instead.
func (b *Broker) Consume(ctx context.Context, topicName, groupName string, max int, leaseDur time.Duration) ([]Message, error) {
	t, g, err := b.resolve(topicName, groupName, true)
	if err != nil {
		return nil, err
	}
	if leaseDur <= 0 {
		leaseDur = b.opts.DefaultLease
	}
	msgs, dead, err := b.deliver(t, g, b.clampMax(max), leaseDur)
	for _, d := range dead {
		b.deadLetter(ctx, t, g, d)
	}
	if err != nil {
		return nil, err
	}
	return msgs, nil
}

// deadItem is an expired message that must go to the DLQ.
type deadItem struct {
	offset   uint64
	attempts int
}

// deliver picks and leases messages under the group lock.
func (b *Broker) deliver(t *topic, g *group, max int, leaseDur time.Duration) ([]Message, []deadItem, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := b.opts.Clock.Now()
	d := delivery{b: b, t: t, g: g, now: now, deadline: now.Add(leaseDur), max: max}

	if err := d.redeliverExpired(); err != nil {
		return nil, d.dead, err
	}
	if err := d.deliverNew(); err != nil {
		return d.out, d.dead, err
	}
	b.opts.Hooks.Delivered(t.name, g.name, len(d.out))
	b.opts.Hooks.Redelivered(t.name, g.name, d.redelivered)
	return d.out, d.dead, nil
}

// delivery is the state of one Consume call while it holds the group lock.
type delivery struct {
	b             *Broker
	t             *topic
	g             *group
	now, deadline time.Time
	max           int
	out           []Message
	bytes         int
	redelivered   int
	dead          []deadItem
}

// fits reports whether a payload of n bytes fits the response byte budget.
// The first message always fits so a large message can't block a group.
func (d *delivery) fits(n int) bool {
	return len(d.out) == 0 || d.bytes+n <= d.b.opts.Limits.MaxReadBytes
}

func (d *delivery) add(rec storage.Record, l *lease) {
	l.handle = newHandle()
	l.deadline = d.deadline
	d.g.handles[l.handle] = rec.Offset
	d.bytes += len(rec.Payload)
	d.out = append(d.out, Message{
		Offset: rec.Offset, Timestamp: rec.Timestamp, Attempt: l.attempt, Handle: l.handle, Payload: rec.Payload,
	})
}

func (d *delivery) redeliverExpired() error {
	g := d.g
	var expired []uint64
	for off, l := range g.inFlight {
		if !l.dying && !d.now.Before(l.deadline) {
			expired = append(expired, off)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i] < expired[j] })
	for _, off := range expired {
		l := g.inFlight[off]
		if !d.t.internal && l.attempt >= d.b.opts.MaxAttempts {
			// Internal topics never dead-letter: there is no DLQ of a DLQ.
			delete(g.handles, l.handle)
			l.handle, l.dying = "", true
			d.dead = append(d.dead, deadItem{offset: off, attempts: l.attempt})
			continue
		}
		if len(d.out) >= d.max {
			continue
		}
		recs, err := d.t.log.Read(off, 1, d.b.opts.Limits.MaxReadBytes)
		if err != nil || len(recs) != 1 {
			return fmt.Errorf("%w: read offset %d: %v", ErrUnavailable, off, err)
		}
		if !d.fits(len(recs[0].Payload)) {
			continue
		}
		delete(g.handles, l.handle) // the old handle stops working now
		l.attempt++
		d.add(recs[0], l)
		d.redelivered++
	}
	return nil
}

func (d *delivery) deliverNew() error {
	g, lim := d.g, d.b.opts.Limits
	n := d.max - len(d.out)
	n = min(n, lim.MaxInFlight-len(g.inFlight))
	if used := g.next - g.committed; used >= lim.MaxUncommitted {
		n = 0
	} else if window := lim.MaxUncommitted - used; window < uint64(n) {
		n = int(window)
	}
	if n <= 0 {
		return nil // limits reached: only acks, nacks and redeliveries move now
	}
	recs, err := d.t.log.Read(g.next, n, lim.MaxReadBytes-d.bytes)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	for _, rec := range recs {
		if !d.fits(len(rec.Payload)) {
			break
		}
		l := &lease{attempt: 1}
		g.inFlight[rec.Offset] = l
		d.add(rec, l)
		g.next = rec.Offset + 1
	}
	return nil
}

// newHandle returns 16 random bytes, hex-encoded. Handles are unguessable
// and live only in memory, so handles from before a restart are unknown.
func newHandle() string {
	var b [16]byte
	rand.Read(b[:]) // never returns an error (Go 1.24+)
	return hex.EncodeToString(b[:])
}

// Ack marks leased messages done. Each handle gets its own result.
func (b *Broker) Ack(topicName, groupName string, handles []string) ([]HandleResult, error) {
	return b.settle(topicName, groupName, handles, true)
}

// Nack expires leases immediately so the messages are redelivered (or
// dead-lettered) on a later Consume.
func (b *Broker) Nack(topicName, groupName string, handles []string) ([]HandleResult, error) {
	return b.settle(topicName, groupName, handles, false)
}

func (b *Broker) settle(topicName, groupName string, handles []string, ack bool) ([]HandleResult, error) {
	t, g, err := b.resolve(topicName, groupName, false)
	if err != nil {
		return nil, err
	}
	res := make([]HandleResult, len(handles))
	if g == nil {
		for i := range res {
			res[i] = HandleUnknown
		}
		return res, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := b.opts.Clock.Now()
	acked := 0
	for i, h := range handles {
		off, ok := g.handles[h]
		if !ok {
			res[i] = HandleUnknown
			continue
		}
		l := g.inFlight[off]
		if !now.Before(l.deadline) {
			res[i] = HandleExpired // even before redelivery: the lease is over
			continue
		}
		res[i] = HandleOK
		if !ack {
			l.deadline = now
			continue
		}
		delete(g.handles, h)
		delete(g.inFlight, off)
		g.markDoneLocked(off)
		acked++
	}
	if acked > 0 {
		b.opts.Hooks.Acked(t.name, g.name, acked)
	}
	return res, nil
}

// markDoneLocked records off as done and advances committed over every
// contiguous done offset.
func (g *group) markDoneLocked(off uint64) {
	g.acked[off] = struct{}{}
	for {
		if _, ok := g.acked[g.committed]; !ok {
			return
		}
		delete(g.acked, g.committed)
		g.committed++
	}
}

func (b *Broker) groupStats(t *topic) []GroupStats {
	t.mu.Lock()
	groups := make([]*group, 0, len(t.groups))
	for _, g := range t.groups {
		groups = append(groups, g)
	}
	t.mu.Unlock()
	sort.Slice(groups, func(i, j int) bool { return groups[i].name < groups[j].name })

	end := t.log.DurableEnd()
	out := make([]GroupStats, 0, len(groups))
	for _, g := range groups {
		g.mu.Lock()
		out = append(out, GroupStats{
			Name: g.name, Committed: g.committed, PersistedCommitted: g.persisted,
			InFlight: len(g.inFlight), Next: g.next,
			Depth: end - g.committed - uint64(len(g.acked)),
		})
		g.mu.Unlock()
	}
	return out
}
