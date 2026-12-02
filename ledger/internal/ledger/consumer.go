package ledger

import (
	"context"
	"errors"
	"log/slog"
	"time"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/ledger/internal/failpoint"
)

// Consumer pulls payment events from Rail and applies them to the ledger.
// It talks to Rail only through the public gRPC client.
type Consumer struct {
	Store  *Store
	Client railv1.BrokerClient
	Topic  string
	Group  string
	Lease  time.Duration
	Batch  int
	Logger *slog.Logger
}

// Run consumes until ctx ends, or until no message has arrived for
// idleExit (if idleExit > 0).
func (c *Consumer) Run(ctx context.Context, idleExit time.Duration) error {
	lastMsg := time.Now()
	for ctx.Err() == nil {
		resp, err := c.Client.Consume(ctx, &railv1.ConsumeRequest{
			Topic: c.Topic, Group: c.Group,
			MaxMessages: uint32(c.Batch), LeaseMs: uint32(c.Lease.Milliseconds()),
		})
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			c.Logger.Warn("consume failed, retrying", "err", err)
			sleep(ctx, 200*time.Millisecond)
			continue
		}
		if len(resp.GetMessages()) == 0 {
			if idleExit > 0 && time.Since(lastMsg) > idleExit {
				return nil
			}
			sleep(ctx, 20*time.Millisecond)
			continue
		}
		lastMsg = time.Now()
		for _, m := range resp.GetMessages() {
			c.handle(ctx, m)
		}
	}
	return nil
}

// handle applies one message: commit the transaction, THEN ack. If we
// crash between the two, Rail redelivers and the dedup row makes the
// replay a no-op. Acking first would lose the event if we crashed before
// committing.
func (c *Consumer) handle(ctx context.Context, m *railv1.Message) {
	log := c.Logger.With("offset", m.GetOffset(), "attempt", m.GetAttempt())
	ev, err := ParseEvent(m.GetPayload())
	if err != nil {
		// Never acked: after max attempts Rail moves it to the DLQ.
		log.Error("rejecting malformed event", "reason", err)
		c.settle(ctx, m, false)
		return
	}
	applied, err := c.Store.Apply(ctx, ev, m.GetOffset())
	if err != nil {
		log.Error("apply failed; nacking for redelivery", "event_id", ev.EventID, "err", err)
		c.settle(ctx, m, false)
		return
	}
	if !applied {
		log.Info("duplicate event skipped", "event_id", ev.EventID)
	}
	failpoint.Inject("after_commit_before_ack")
	c.settle(ctx, m, true)
}

func (c *Consumer) settle(ctx context.Context, m *railv1.Message, ack bool) {
	handles := []string{m.GetReceiptHandle()}
	var results []railv1.HandleResult
	var err error
	if ack {
		var r *railv1.AckResponse
		r, err = c.Client.Ack(ctx, &railv1.AckRequest{Topic: c.Topic, Group: c.Group, ReceiptHandles: handles})
		results = r.GetResults()
	} else {
		var r *railv1.NackResponse
		r, err = c.Client.Nack(ctx, &railv1.NackRequest{Topic: c.Topic, Group: c.Group, ReceiptHandles: handles})
		results = r.GetResults()
	}
	if err == nil && len(results) == 1 && results[0] != railv1.HandleResult_HANDLE_RESULT_OK {
		err = errors.New(results[0].String())
	}
	if err != nil {
		// Harmless: the lease expires and the event is redelivered; if it
		// was committed, the dedup check skips it.
		c.Logger.Warn("ack/nack not applied", "offset", m.GetOffset(), "ack", ack, "err", err)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
