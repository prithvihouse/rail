package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// fileHeaderSize is the log file header: magic(8) version(2) reserved(6).
	fileHeaderSize = 16
	// recordHeaderSize is offset(8) timestamp(8) payload_len(4) crc32c(4).
	recordHeaderSize = 24
	formatVersion    = 1

	// MaxPayload is the largest payload a client may publish.
	MaxPayload = 1 << 20
	// MaxInternalPayload is the largest payload the broker itself writes
	// (DLQ envelopes carry a client payload plus a little metadata).
	MaxInternalPayload = MaxPayload + 4<<10
	// maxRecordSize bounds one record on disk. Recovery uses it to decide
	// whether a bad record can be a torn final write.
	maxRecordSize = recordHeaderSize + MaxInternalPayload
)

var (
	magic    = [8]byte{'R', 'A', 'I', 'L', '_', 'L', 'O', 'G'}
	crcTable = crc32.MakeTable(crc32.Castagnoli)

	// errShort means the bytes end before the record does.
	errShort = errors.New("record cut short")
	// errBadLength means the length field is larger than any record we write.
	errBadLength = errors.New("impossible payload length")
	// errBadCRC means the checksum does not match the contents.
	errBadCRC = errors.New("crc mismatch")
)

// Record is one message stored in a log.
type Record struct {
	Offset    uint64
	Timestamp int64 // unix nanoseconds, set by the broker at append time
	Payload   []byte
}

// encodeFileHeader returns the 16-byte header written at the start of a log.
func encodeFileHeader() []byte {
	h := make([]byte, fileHeaderSize)
	copy(h, magic[:])
	binary.BigEndian.PutUint16(h[8:], formatVersion)
	return h
}

// checkFileHeader validates a file header.
func checkFileHeader(h []byte) error {
	if len(h) < fileHeaderSize || [8]byte(h[:8]) != magic {
		return errors.New("missing or wrong magic")
	}
	if v := binary.BigEndian.Uint16(h[8:]); v != formatVersion {
		return fmt.Errorf("unsupported format version %d", v)
	}
	return nil
}

// appendRecord encodes a record onto dst and returns the extended slice.
func appendRecord(dst []byte, off uint64, ts int64, payload []byte) []byte {
	var h [recordHeaderSize]byte
	binary.BigEndian.PutUint64(h[0:], off)
	binary.BigEndian.PutUint64(h[8:], uint64(ts))
	binary.BigEndian.PutUint32(h[16:], uint32(len(payload)))
	crc := crc32.Update(0, crcTable, h[:20])
	crc = crc32.Update(crc, crcTable, payload)
	binary.BigEndian.PutUint32(h[20:], crc)
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

// payloadLen reads the length field of a record header, rejecting lengths
// no writer could have produced so a corrupt header can't make us allocate
// or read gigabytes.
func payloadLen(h []byte) (int, error) {
	n := binary.BigEndian.Uint32(h[16:20])
	if n > MaxInternalPayload {
		return 0, errBadLength
	}
	return int(n), nil
}

// parseRecord decodes the record at the start of b and returns it with the
// number of bytes it used. The payload aliases b.
func parseRecord(b []byte) (Record, int, error) {
	if len(b) < recordHeaderSize {
		return Record{}, 0, errShort
	}
	n, err := payloadLen(b)
	if err != nil {
		return Record{}, 0, err
	}
	size := recordHeaderSize + n
	if len(b) < size {
		return Record{}, 0, errShort
	}
	crc := crc32.Update(0, crcTable, b[:20])
	crc = crc32.Update(crc, crcTable, b[recordHeaderSize:size])
	if crc != binary.BigEndian.Uint32(b[20:24]) {
		return Record{}, 0, errBadCRC
	}
	return Record{
		Offset:    binary.BigEndian.Uint64(b[0:]),
		Timestamp: int64(binary.BigEndian.Uint64(b[8:])),
		Payload:   b[recordHeaderSize:size],
	}, size, nil
}
