package broker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/prithvihouse/rail/internal/failpoint"
	"github.com/prithvihouse/rail/internal/storage"
)

// A checkpoint file holds one group's committed offset:
// [committed uint64][crc32c uint32], big-endian, 12 bytes.
const checkpointSize = 12

var checkpointCRC = crc32.MakeTable(crc32.Castagnoli)

func (b *Broker) groupsDir(topic string) string {
	return filepath.Join(b.opts.DataDir, topic, "groups")
}

func encodeCheckpoint(committed uint64) []byte {
	buf := make([]byte, checkpointSize)
	binary.BigEndian.PutUint64(buf, committed)
	binary.BigEndian.PutUint32(buf[8:], crc32.Checksum(buf[:8], checkpointCRC))
	return buf
}

func decodeCheckpoint(buf []byte) (uint64, error) {
	if len(buf) != checkpointSize {
		return 0, fmt.Errorf("size %d, want %d", len(buf), checkpointSize)
	}
	if crc32.Checksum(buf[:8], checkpointCRC) != binary.BigEndian.Uint32(buf[8:]) {
		return 0, errors.New("crc mismatch")
	}
	return binary.BigEndian.Uint64(buf), nil
}

// writeCheckpoint atomically replaces a checkpoint file: temp file, fsync,
// rename, fsync directory. A crash leaves the old or the new value.
func writeCheckpoint(path string, committed uint64) error {
	return storage.WriteFileAtomic(path, encodeCheckpoint(committed), func() {
		failpoint.Inject("before_checkpoint_rename")
	})
}

// loadCheckpoints restores the groups of one topic and checks each
// checkpoint against the recovered log. Rail never edits a checkpoint to
// make startup succeed, not even with -repair: a checkpoint past the log
// end means acknowledged data or consumer progress was lost, and a human
// must decide what to do.
func (b *Broker) loadCheckpoints(t *topic) error {
	dir := b.groupsDir(t.name)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	end := t.log.DurableEnd()
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".offset")
		if !ok {
			continue // e.g. a .tmp left by a crash before rename
		}
		path := filepath.Join(dir, e.Name())
		if err := ValidatePublicName("group", name); err != nil {
			return fmt.Errorf("malformed checkpoint %s: bad group name", path)
		}
		buf, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read checkpoint %s: %w", path, err)
		}
		committed, err := decodeCheckpoint(buf)
		if err != nil {
			return fmt.Errorf("malformed checkpoint %s: %v", path, err)
		}
		if committed > end {
			return fmt.Errorf("checkpoint for group %q on topic %q is at offset %d, past the recovered log end %d; "+
				"refusing to start (Rail never edits checkpoints)", name, t.name, committed, end)
		}
		t.groups[name] = newGroup(name, committed)
	}
	return nil
}

// runCheckpoints is the single broker-wide checkpoint goroutine.
func (b *Broker) runCheckpoints() {
	defer close(b.checkpointsDone)
	tick := time.NewTicker(b.opts.CheckpointInterval)
	defer tick.Stop()
	for {
		select {
		case <-b.stopCheckpoints:
			return
		case <-tick.C:
			b.persistCheckpoints()
		}
	}
}

// persistCheckpoints writes every group whose committed offset changed. A
// failed write is logged and counted, and the group stays dirty so the
// next tick retries. persisted only moves after a successful write, so
// Stats never reports an in-memory checkpoint as durable.
func (b *Broker) persistCheckpoints() error {
	var errs []error
	for _, t := range b.allTopics() {
		end := t.log.DurableEnd()
		t.mu.Lock()
		groups := make([]*group, 0, len(t.groups))
		for _, g := range t.groups {
			groups = append(groups, g)
		}
		t.mu.Unlock()
		for _, g := range groups {
			if err := b.checkpointGroup(t, g, end); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (b *Broker) checkpointGroup(t *topic, g *group, end uint64) error {
	g.mu.Lock()
	committed, dirty := g.committed, g.committed != g.persisted
	depth := end - g.committed - uint64(len(g.acked))
	g.mu.Unlock()
	b.opts.Hooks.GroupDepth(t.name, g.name, depth)
	if !dirty {
		return nil
	}
	err := storage.MkdirDurable(b.groupsDir(t.name))
	if err == nil {
		err = b.opts.WriteCheckpoint(filepath.Join(b.groupsDir(t.name), g.name+".offset"), committed)
	}
	if err != nil {
		b.opts.Hooks.CheckpointError(t.name, g.name)
		b.opts.Logger.Error("checkpoint failed; will retry", "topic", t.name, "group", g.name, "err", err)
		return fmt.Errorf("checkpoint %s/%s: %w", t.name, g.name, err)
	}
	g.mu.Lock()
	if committed > g.persisted {
		g.persisted = committed
	}
	g.mu.Unlock()
	return nil
}

// ReadCheckpoint returns the committed offset stored in a checkpoint file.
// The crash-test harness uses it to compare disk state with what a
// restarted broker reports.
func ReadCheckpoint(path string) (uint64, error) {
	buf, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	c, err := decodeCheckpoint(buf)
	if err != nil {
		return 0, fmt.Errorf("malformed checkpoint %s: %w", path, err)
	}
	return c, nil
}
