package broker

import (
	"fmt"
	"sync"
	"syscall"
	"time"
)

// diskChecker refuses publishes when free space drops below a minimum, so
// the broker fails politely (ResourceExhausted) before a write hits ENOSPC
// and marks a whole log failed. statfs is cached for a second because it
// is a syscall on the publish path.
type diskChecker struct {
	dir string
	min uint64

	mu        sync.Mutex
	checkedAt time.Time
	free      uint64
	err       error
}

func (d *diskChecker) check() error {
	if d.min == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if time.Since(d.checkedAt) > time.Second {
		d.free, d.err = freeBytes(d.dir)
		d.checkedAt = time.Now()
	}
	if d.err != nil {
		return fmt.Errorf("%w: statfs: %v", ErrUnavailable, d.err)
	}
	if d.free < d.min {
		return fmt.Errorf("%w: only %d bytes free on data disk, need %d", ErrResourceExhausted, d.free, d.min)
	}
	return nil
}

func freeBytes(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}
