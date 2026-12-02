package storage

import "time"

// Hooks receives storage events. internal/metrics implements it so that
// storage never imports Prometheus. log is the log's name (its topic).
type Hooks interface {
	StorageError(log string)
	RecoveryTruncation(log string)
	FsyncDuration(log string, d time.Duration)
	BatchSize(log string, records int)
}

// NopHooks ignores every event.
type NopHooks struct{}

func (NopHooks) StorageError(string)                 {}
func (NopHooks) RecoveryTruncation(string)           {}
func (NopHooks) FsyncDuration(string, time.Duration) {}
func (NopHooks) BatchSize(string, int)               {}
