package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
)

// recovered is what scanning a log file found.
type recovered struct {
	index     []int64 // file position of each record, indexed by offset
	size      int64   // file size after any truncation
	truncated bool
}

// recoverLog scans the whole file, checks every record and rebuilds the
// index. See the recovery table in DESIGN.md:
//   - bad header or out-of-sequence offset: fail
//   - bad record near the end (a torn final write): truncate it
//   - bad record with more data after it: fail unless repair is set
func recoverLog(f File, repair bool, logger *slog.Logger) (recovered, error) {
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, math.MaxInt64), 1<<20)
	hdr := make([]byte, fileHeaderSize)
	if _, err := io.ReadFull(r, hdr); err != nil && !isEOF(err) {
		return recovered{}, fmt.Errorf("read file header: %w", err)
	}
	if err := checkFileHeader(hdr); err != nil {
		return recovered{}, fmt.Errorf("file header: %w", err)
	}

	var index []int64
	pos := int64(fileHeaderSize)
	buf := make([]byte, recordHeaderSize, 4096)
	for off := uint64(0); ; off++ {
		size, bad, err := readRecord(r, &buf, off)
		if err != nil {
			return recovered{}, fmt.Errorf("record at byte %d: %w", pos, err)
		}
		if size == 0 && bad == nil {
			return recovered{index: index, size: pos}, nil // clean end of file
		}
		if bad != nil {
			if err := truncateBadTail(f, pos, off, bad, repair, logger); err != nil {
				return recovered{}, err
			}
			return recovered{index: index, size: pos, truncated: true}, nil
		}
		index = append(index, pos)
		pos += int64(size)
	}
}

// readRecord reads the next record. It returns (0, nil, nil) at a clean end
// of file, a non-nil bad for a torn or corrupt record, and err for an I/O
// error or a valid record with the wrong offset (which no torn write can
// produce, so it means a bug or tampering).
func readRecord(r *bufio.Reader, buf *[]byte, want uint64) (size int, bad, err error) {
	b := (*buf)[:recordHeaderSize]
	if _, err := io.ReadFull(r, b); err != nil {
		if errors.Is(err, io.EOF) {
			return 0, nil, nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, errShort, nil
		}
		return 0, nil, err
	}
	n, err := payloadLen(b)
	if err != nil {
		return 0, err, nil
	}
	if cap(b) < recordHeaderSize+n {
		nb := make([]byte, recordHeaderSize+n)
		copy(nb, b)
		b = nb
	}
	b = b[:recordHeaderSize+n]
	*buf = b
	if _, err := io.ReadFull(r, b[recordHeaderSize:]); err != nil {
		if isEOF(err) {
			return 0, errShort, nil
		}
		return 0, nil, err
	}
	rec, size, err := parseRecord(b)
	if err != nil {
		return 0, err, nil
	}
	if rec.Offset != want {
		return 0, nil, fmt.Errorf("offset out of sequence: got %d, want %d", rec.Offset, want)
	}
	return size, nil, nil
}

// truncateBadTail decides what to do with a bad record at pos. A torn final
// write can only leave at most one record's worth of garbage at the end, so
// anything bigger is corruption in the middle of the log and we refuse to
// silently delete it.
func truncateBadTail(f File, pos int64, off uint64, bad error, repair bool, logger *slog.Logger) error {
	tail, err := io.Copy(io.Discard, io.NewSectionReader(f, pos, math.MaxInt64-pos))
	if err != nil {
		return fmt.Errorf("measure tail: %w", err)
	}
	torn := tail <= maxRecordSize
	if !torn && !repair {
		return fmt.Errorf("corrupt record at byte %d (offset %d): %v, with %d bytes after it; "+
			"this is not a torn final write, refusing to start (-repair truncates here, "+
			"acknowledged data may be lost)", pos, off, bad, tail)
	}
	if torn {
		logger.Error("recovery: truncating torn final write",
			"byte", pos, "offset", off, "reason", bad.Error(), "bytes_removed", tail)
	} else {
		logger.Error("recovery: -repair truncating corrupt log; ACKNOWLEDGED DATA MAY BE LOST",
			"byte", pos, "offset", off, "reason", bad.Error(), "bytes_removed", tail)
	}
	if err := f.Truncate(pos); err != nil {
		return fmt.Errorf("truncate at %d: %w", pos, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync after truncate: %w", err)
	}
	return nil
}

func isEOF(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
