// Package broker manages topics, consumer groups, leases, checkpoints, the
// dead-letter queue and resource limits on top of internal/storage.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prithvihouse/rail/internal/storage"
)

// Limits bounds memory, disk and fan-out. Exceeding a publish-side limit
// returns ErrResourceExhausted.
type Limits struct {
	MaxPayload         int    // client payload bytes
	MaxReadMessages    int    // per Read/Consume response
	MaxReadBytes       int    // payload bytes per Read/Consume response
	MaxInFlight        int    // leased messages per group
	MaxUncommitted     uint64 // next - committed per group
	MaxPendingPerTopic int64  // publishes waiting for fsync per topic
	MaxPendingBytes    int64  // payload bytes waiting for fsync, broker-wide
	MaxTopics          int    // public topics
	MaxGroupsPerTopic  int
	MinFreeBytes       uint64 // refuse publishes below this much free disk
}

// DefaultLimits returns the limits from the spec.
func DefaultLimits() Limits {
	return Limits{
		MaxPayload:         storage.MaxPayload,
		MaxReadMessages:    100,
		MaxReadBytes:       4 << 20,
		MaxInFlight:        10_000,
		MaxUncommitted:     50_000,
		MaxPendingPerTopic: 1024,
		MaxPendingBytes:    64 << 20,
		MaxTopics:          100,
		MaxGroupsPerTopic:  50,
		MinFreeBytes:       1 << 30,
	}
}

// Options configures a Broker.
type Options struct {
	DataDir            string
	Policy             storage.Policy
	BatchInterval      time.Duration
	BatchSize          int
	Repair             bool
	Limits             Limits
	MaxAttempts        int           // deliveries before dead-lettering; default 3
	DefaultLease       time.Duration // default 30s
	CheckpointInterval time.Duration // default 100ms
	Hooks              Hooks
	Logger             *slog.Logger
	Clock              Clock
	// WriteCheckpoint persists one group's committed offset. Tests replace
	// it to inject failures. Default writeCheckpoint.
	WriteCheckpoint func(path string, committed uint64) error
}

func (o *Options) setDefaults() {
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 3
	}
	if o.DefaultLease <= 0 {
		o.DefaultLease = 30 * time.Second
	}
	if o.CheckpointInterval <= 0 {
		o.CheckpointInterval = 100 * time.Millisecond
	}
	if o.Hooks == nil {
		o.Hooks = NopHooks{}
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Clock == nil {
		o.Clock = realClock{}
	}
	if o.WriteCheckpoint == nil {
		o.WriteCheckpoint = writeCheckpoint
	}
}

// Broker owns every topic in one data directory.
type Broker struct {
	opts    Options
	disk    *diskChecker
	unlock  func() error
	closing atomic.Bool

	pendingBytes atomic.Int64

	mu     sync.RWMutex // guards topics
	topics map[string]*topic

	stopCheckpoints chan struct{}
	checkpointsDone chan struct{}

	closeOnce sync.Once
	closeErr  error
}

type topic struct {
	name     string
	internal bool
	log      *storage.Log
	pending  atomic.Int64 // publishes waiting for fsync

	mu     sync.Mutex // guards groups
	groups map[string]*group
}

// Open locks the data directory, recovers every topic log and loads
// consumer checkpoints. It fails if any log or checkpoint is unusable.
func Open(opts Options) (*Broker, error) {
	opts.setDefaults()
	unlock, err := storage.LockDir(opts.DataDir)
	if err != nil {
		return nil, err
	}
	b := &Broker{
		opts:            opts,
		disk:            &diskChecker{dir: opts.DataDir, min: opts.Limits.MinFreeBytes},
		unlock:          unlock,
		topics:          map[string]*topic{},
		stopCheckpoints: make(chan struct{}),
		checkpointsDone: make(chan struct{}),
	}
	if err := b.loadTopics(); err != nil {
		b.closeLogs(context.Background())
		unlock()
		return nil, err
	}
	go b.runCheckpoints()
	return b, nil
}

func (b *Broker) loadTopics() error {
	entries, err := os.ReadDir(b.opts.DataDir)
	if err != nil {
		return fmt.Errorf("read data dir: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		internal, err := validateTopic(e.Name())
		if err != nil {
			b.opts.Logger.Warn("ignoring directory that is not a topic", "dir", e.Name())
			continue
		}
		t, err := b.openTopic(e.Name(), internal)
		if err != nil {
			return err
		}
		if err := b.loadCheckpoints(t); err != nil {
			return err
		}
		b.topics[t.name] = t
	}
	return nil
}

func (b *Broker) openTopic(name string, internal bool) (*topic, error) {
	l, err := storage.Open(filepath.Join(b.opts.DataDir, name), storage.Options{
		Name:          name,
		Policy:        b.opts.Policy,
		BatchInterval: b.opts.BatchInterval,
		BatchSize:     b.opts.BatchSize,
		Repair:        b.opts.Repair,
		Hooks:         b.opts.Hooks,
		Logger:        b.opts.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("topic %s: %w", name, err)
	}
	return &topic{name: name, internal: internal, log: l, groups: map[string]*group{}}, nil
}

// getTopic returns an existing topic, or creates it if create is set.
func (b *Broker) getTopic(name string, internal, create bool) (*topic, error) {
	b.mu.RLock()
	t, ok := b.topics[name]
	b.mu.RUnlock()
	if ok {
		return t, nil
	}
	if !create {
		return nil, fmt.Errorf("%w: topic %q", ErrNotFound, name)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.topics[name]; ok {
		return t, nil
	}
	if b.closing.Load() {
		return nil, fmt.Errorf("%w: shutting down", ErrUnavailable)
	}
	// Internal (DLQ) topics don't count: refusing one would leave a poison
	// message stuck, and they are already bounded by topics x groups.
	if !internal && b.publicTopicsLocked() >= b.opts.Limits.MaxTopics {
		return nil, fmt.Errorf("%w: topic limit %d reached", ErrResourceExhausted, b.opts.Limits.MaxTopics)
	}
	t, err := b.openTopic(name, internal)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	b.topics[name] = t
	return t, nil
}

func (b *Broker) publicTopicsLocked() int {
	n := 0
	for _, t := range b.topics {
		if !t.internal {
			n++
		}
	}
	return n
}

// Publish appends payload to topic, creating the topic on first use. Under
// a safe fsync policy it returns only after the record is durable. An error
// does not mean the record was not saved.
func (b *Broker) Publish(ctx context.Context, topicName string, payload []byte) (uint64, error) {
	start := time.Now()
	if b.closing.Load() {
		return 0, fmt.Errorf("%w: shutting down", ErrUnavailable)
	}
	if isInternalName(topicName) {
		return 0, fmt.Errorf("%w: cannot publish to internal topic %q", ErrPermissionDenied, topicName)
	}
	if err := ValidatePublicName("topic", topicName); err != nil {
		return 0, err
	}
	if len(payload) > b.opts.Limits.MaxPayload {
		return 0, fmt.Errorf("%w: payload is %d bytes, max %d", ErrResourceExhausted, len(payload), b.opts.Limits.MaxPayload)
	}
	if err := b.disk.check(); err != nil {
		return 0, err
	}
	n := int64(len(payload))
	defer b.pendingBytes.Add(-n)
	if b.pendingBytes.Add(n) > b.opts.Limits.MaxPendingBytes {
		return 0, fmt.Errorf("%w: too many pending publish bytes", ErrResourceExhausted)
	}
	t, err := b.getTopic(topicName, false, true)
	if err != nil {
		return 0, err
	}
	defer t.pending.Add(-1)
	if t.pending.Add(1) > b.opts.Limits.MaxPendingPerTopic {
		return 0, fmt.Errorf("%w: too many pending publishes on %q", ErrResourceExhausted, topicName)
	}
	off, err := t.log.Append(ctx, payload)
	if err != nil {
		return 0, storageErr(err)
	}
	b.opts.Hooks.Published(topicName, time.Since(start))
	return off, nil
}

// storageErr classifies a storage error for the API.
func storageErr(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, storage.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrResourceExhausted, err)
	default:
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
}

// Read returns durable records from any topic, ignoring consumer groups.
func (b *Broker) Read(topicName string, from uint64, max int) ([]storage.Record, error) {
	if b.closing.Load() {
		return nil, fmt.Errorf("%w: shutting down", ErrUnavailable)
	}
	internal, err := validateTopic(topicName)
	if err != nil {
		return nil, err
	}
	t, err := b.getTopic(topicName, internal, false)
	if err != nil {
		return nil, err
	}
	recs, err := t.log.Read(from, b.clampMax(max), b.opts.Limits.MaxReadBytes)
	if err != nil {
		return nil, storageErr(err)
	}
	return recs, nil
}

func (b *Broker) clampMax(max int) int {
	if max <= 0 || max > b.opts.Limits.MaxReadMessages {
		return b.opts.Limits.MaxReadMessages
	}
	return max
}

// TopicStats is a snapshot of one topic.
type TopicStats struct {
	Name       string
	DurableEnd uint64
	Failed     bool
	Groups     []GroupStats
}

// Stats returns a snapshot of every topic and group, sorted by name.
func (b *Broker) Stats() []TopicStats {
	b.mu.RLock()
	topics := make([]*topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	b.mu.RUnlock()
	sort.Slice(topics, func(i, j int) bool { return topics[i].name < topics[j].name })

	out := make([]TopicStats, 0, len(topics))
	for _, t := range topics {
		out = append(out, TopicStats{
			Name:       t.name,
			DurableEnd: t.log.DurableEnd(),
			Failed:     t.log.Err() != nil,
			Groups:     b.groupStats(t),
		})
	}
	return out
}

func (b *Broker) allTopics() []*topic {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*topic, 0, len(b.topics))
	for _, t := range b.topics {
		out = append(out, t)
	}
	return out
}

// BeginShutdown makes every new request fail with ErrUnavailable.
func (b *Broker) BeginShutdown() { b.closing.Store(true) }

// Close stops accepting requests, flushes every log and resolves every
// waiting publisher (success or error) before ctx's deadline, then persists
// checkpoints, closes files and releases the data-dir lock.
// Calling Close again returns the first result.
func (b *Broker) Close(ctx context.Context) error {
	b.closeOnce.Do(func() {
		b.BeginShutdown()
		errs := []error{b.closeLogs(ctx)}
		close(b.stopCheckpoints)
		<-b.checkpointsDone
		errs = append(errs, b.persistCheckpoints(), b.unlock())
		b.closeErr = errors.Join(errs...)
	})
	return b.closeErr
}

// closeLogs closes all logs in parallel so one slow fsync doesn't eat the
// whole shutdown budget of the others.
func (b *Broker) closeLogs(ctx context.Context) error {
	topics := b.allTopics()
	errs := make([]error, len(topics))
	var wg sync.WaitGroup
	for i, t := range topics {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = t.log.Close(ctx)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
