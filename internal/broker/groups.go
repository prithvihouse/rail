package broker

// Consumer groups arrive in Phase 3.

type group struct{}

// GroupStats is a snapshot of one consumer group.
type GroupStats struct {
	Name               string
	Committed          uint64
	PersistedCommitted uint64
	InFlight           int
	Depth              uint64
	Next               uint64
}

func (b *Broker) groupStats(*topic) []GroupStats { return nil }
