package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

// File is the small slice of *os.File that storage needs. Tests swap in
// implementations that block, fail or write short to exercise failure paths.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	ReadAt(p []byte, off int64) (int, error)
	Truncate(size int64) error
	Close() error
}

// OpenOSFile opens path for appending. O_APPEND makes every Write land at the
// current end of file, including after a recovery truncation.
func OpenOSFile(path string) (File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
}

// SyncDir fsyncs a directory so that a newly created, renamed or removed
// entry in it survives a crash. Without this the file's data can be durable
// while its name is not.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open dir %s: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync dir %s: %w", dir, err)
	}
	return nil
}

// MkdirDurable creates dir (and missing parents) and fsyncs the parent so the
// new directory entry is durable.
func MkdirDurable(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	return SyncDir(filepath.Dir(dir))
}

// WriteFileAtomic replaces path with data: write a temp file, fsync it,
// call beforeRename (a crash-test hook, may be nil), rename over path, fsync
// the directory. A crash leaves either the old or the new contents.
func WriteFileAtomic(path string, data []byte, beforeRename func()) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create %s: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmp, err)
	}
	if beforeRename != nil {
		beforeRename()
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s: %w", tmp, err)
	}
	return SyncDir(filepath.Dir(path))
}
