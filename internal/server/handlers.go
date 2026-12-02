// Package server exposes the broker over gRPC and runs the broker's
// lifecycle (listeners, metrics endpoint, graceful shutdown).
package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	railv1 "github.com/prithvihouse/rail/api/gen/rail/v1"
	"github.com/prithvihouse/rail/internal/broker"
)

// handlers implements railv1.BrokerServer by translating between protobuf
// messages and broker calls. Validation lives in the broker so that every
// caller (gRPC, tests) gets the same rules.
type handlers struct {
	railv1.UnimplementedBrokerServer
	b *broker.Broker
}

func (h *handlers) Publish(ctx context.Context, req *railv1.PublishRequest) (*railv1.PublishResponse, error) {
	off, err := h.b.Publish(ctx, req.GetTopic(), req.GetPayload())
	if err != nil {
		return nil, toStatus(err)
	}
	return &railv1.PublishResponse{Offset: off}, nil
}

func (h *handlers) Read(ctx context.Context, req *railv1.ReadRequest) (*railv1.ReadResponse, error) {
	recs, err := h.b.Read(req.GetTopic(), req.GetFromOffset(), int(req.GetMaxMessages()))
	if err != nil {
		return nil, toStatus(err)
	}
	out := make([]*railv1.Record, len(recs))
	for i, r := range recs {
		out[i] = &railv1.Record{Offset: r.Offset, TimestampUnixNano: r.Timestamp, Payload: r.Payload}
	}
	return &railv1.ReadResponse{Records: out}, nil
}

func (h *handlers) Consume(ctx context.Context, req *railv1.ConsumeRequest) (*railv1.ConsumeResponse, error) {
	lease := time.Duration(req.GetLeaseMs()) * time.Millisecond
	msgs, err := h.b.Consume(ctx, req.GetTopic(), req.GetGroup(), int(req.GetMaxMessages()), lease)
	if err != nil {
		return nil, toStatus(err)
	}
	out := make([]*railv1.Message, len(msgs))
	for i, m := range msgs {
		out[i] = &railv1.Message{
			Offset: m.Offset, TimestampUnixNano: m.Timestamp, Attempt: uint32(m.Attempt),
			ReceiptHandle: m.Handle, Payload: m.Payload,
		}
	}
	return &railv1.ConsumeResponse{Messages: out}, nil
}

func (h *handlers) Ack(ctx context.Context, req *railv1.AckRequest) (*railv1.AckResponse, error) {
	res, err := h.b.Ack(req.GetTopic(), req.GetGroup(), req.GetReceiptHandles())
	if err != nil {
		return nil, toStatus(err)
	}
	return &railv1.AckResponse{Results: toResults(res)}, nil
}

func (h *handlers) Nack(ctx context.Context, req *railv1.NackRequest) (*railv1.NackResponse, error) {
	res, err := h.b.Nack(req.GetTopic(), req.GetGroup(), req.GetReceiptHandles())
	if err != nil {
		return nil, toStatus(err)
	}
	return &railv1.NackResponse{Results: toResults(res)}, nil
}

func toResults(res []broker.HandleResult) []railv1.HandleResult {
	out := make([]railv1.HandleResult, len(res))
	for i, r := range res {
		switch r {
		case broker.HandleOK:
			out[i] = railv1.HandleResult_HANDLE_RESULT_OK
		case broker.HandleExpired:
			out[i] = railv1.HandleResult_HANDLE_RESULT_EXPIRED
		default:
			out[i] = railv1.HandleResult_HANDLE_RESULT_UNKNOWN
		}
	}
	return out
}

func (h *handlers) Stats(ctx context.Context, _ *railv1.StatsRequest) (*railv1.StatsResponse, error) {
	var resp railv1.StatsResponse
	for _, t := range h.b.Stats() {
		ts := &railv1.TopicStats{Name: t.Name, DurableEnd: t.DurableEnd, Failed: t.Failed}
		for _, g := range t.Groups {
			ts.Groups = append(ts.Groups, &railv1.GroupStats{
				Name: g.Name, Committed: g.Committed, PersistedCommitted: g.PersistedCommitted,
				InFlight: uint32(g.InFlight), Depth: g.Depth, Next: g.Next,
			})
		}
		resp.Topics = append(resp.Topics, ts)
	}
	return &resp, nil
}

// toStatus maps broker error kinds to gRPC codes.
func toStatus(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, broker.ErrInvalidArgument):
		code = codes.InvalidArgument
	case errors.Is(err, broker.ErrNotFound):
		code = codes.NotFound
	case errors.Is(err, broker.ErrPermissionDenied):
		code = codes.PermissionDenied
	case errors.Is(err, broker.ErrResourceExhausted):
		code = codes.ResourceExhausted
	case errors.Is(err, broker.ErrUnavailable):
		code = codes.Unavailable
	case errors.Is(err, broker.ErrFailedPrecondition):
		code = codes.FailedPrecondition
	}
	return status.Error(code, err.Error())
}
