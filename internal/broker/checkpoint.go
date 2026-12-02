package broker

func (b *Broker) loadCheckpoints(*topic) error { return nil }
func (b *Broker) persistCheckpoints() error    { return nil }
func writeCheckpoint(string, uint64) error     { return nil }
func (b *Broker) runCheckpoints()              { close(b.checkpointsDone) }
