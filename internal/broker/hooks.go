package broker

import (
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

// Hooks receives broker events; internal/metrics implements it. Labels are
// only topic and group names, which the topic and group limits bound.
type Hooks interface {
	storage.Hooks
	Published(topic string, latency time.Duration)
	Delivered(topic, group string, n int)
	Redelivered(topic, group string, n int)
	Acked(topic, group string, n int)
	DeadLettered(topic, group string)
	CheckpointError(topic, group string)
	GroupDepth(topic, group string, depth uint64)
}

// NopHooks ignores every event.
type NopHooks struct{ storage.NopHooks }

func (NopHooks) Published(string, time.Duration)   {}
func (NopHooks) Delivered(string, string, int)     {}
func (NopHooks) Redelivered(string, string, int)   {}
func (NopHooks) Acked(string, string, int)         {}
func (NopHooks) DeadLettered(string, string)       {}
func (NopHooks) CheckpointError(string, string)    {}
func (NopHooks) GroupDepth(string, string, uint64) {}

// Clock lets tests control time for lease expiry.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
