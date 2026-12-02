package broker

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/failpoint"
)

// deadLetter moves one message to __dlq.<topic>~<group>. The DLQ record
// must be durable before the source message is marked done; a crash in
// between leaves the source undone, so it is dead-lettered again later and
// the DLQ may hold a duplicate (with the same stable ID). That is allowed:
// DLQ delivery is at-least-once, never at-most-once.
func (b *Broker) deadLetter(ctx context.Context, t *topic, g *group, d deadItem) {
	// The client may give up on its Consume; the DLQ write must not.
	ctx = context.WithoutCancel(ctx)
	if err := b.appendDeadLetter(ctx, t, g, d); err != nil {
		b.opts.Logger.Error("dead-letter failed; will retry on a later Consume",
			"topic", t.name, "group", g.name, "offset", d.offset, "err", err)
		g.mu.Lock()
		if l, ok := g.inFlight[d.offset]; ok {
			l.dying = false // still expired with attempts >= max: retried next Consume
		}
		g.mu.Unlock()
		return
	}
	failpoint.Inject("after_dlq_before_done")
	g.mu.Lock()
	delete(g.inFlight, d.offset)
	g.markDoneLocked(d.offset)
	g.mu.Unlock()
	b.opts.Hooks.DeadLettered(t.name, g.name)
	b.opts.Logger.Warn("message dead-lettered", "topic", t.name, "group", g.name,
		"offset", d.offset, "attempts", d.attempts)
}

func (b *Broker) appendDeadLetter(ctx context.Context, t *topic, g *group, d deadItem) error {
	recs, err := t.log.Read(d.offset, 1, b.opts.Limits.MaxReadBytes)
	if err != nil || len(recs) != 1 {
		return fmt.Errorf("read source offset %d: %v", d.offset, err)
	}
	env, err := proto.Marshal(&railv1.DeadLetter{
		Id:           DeadLetterID(t.name, g.name, d.offset),
		SourceTopic:  t.name,
		Group:        g.name,
		SourceOffset: d.offset,
		Attempts:     uint32(d.attempts),
		Payload:      recs[0].Payload,
	})
	if err != nil {
		return fmt.Errorf("marshal dead letter: %w", err)
	}
	dlq, err := b.getTopic(DLQName(t.name, g.name), true, true)
	if err != nil {
		return err
	}
	if _, err := dlq.log.Append(ctx, env); err != nil {
		return fmt.Errorf("append to %s: %w", dlq.name, err)
	}
	return nil
}

// DeadLetterID is the stable ID consumers of a DLQ use to drop duplicates.
func DeadLetterID(topic, group string, offset uint64) string {
	return fmt.Sprintf("%s/%s/%d", topic, group, offset)
}
