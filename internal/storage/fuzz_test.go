package storage

import (
	"bytes"
	"testing"
)

func FuzzParseRecord(f *testing.F) {
	f.Add(appendRecord(nil, 0, 1, []byte("hello")))
	f.Add(appendRecord(nil, 42, -1, nil))
	f.Add([]byte{0, 1, 2})
	f.Fuzz(func(t *testing.T, b []byte) {
		rec, n, err := parseRecord(b)
		if err != nil {
			return
		}
		// Anything that parses must re-encode to exactly the same bytes.
		again := appendRecord(nil, rec.Offset, rec.Timestamp, rec.Payload)
		if !bytes.Equal(again, b[:n]) {
			t.Fatalf("re-encoded record differs")
		}
	})
}

func FuzzRecover(f *testing.F) {
	var valid []byte
	for i := uint64(0); i < 3; i++ {
		valid = appendRecord(valid, i, int64(i), []byte("payload"))
	}
	f.Add(valid, false)
	f.Add(valid[:len(valid)-5], false)
	f.Add(append(valid, 0xff, 0xff), true)
	f.Add([]byte{}, false)
	f.Fuzz(func(t *testing.T, body []byte, repair bool) {
		m := &memFile{data: append(encodeFileHeader(), body...)}
		rec, err := recoverLog(m, repair, quietLogger)
		if err != nil {
			return
		}
		if int64(len(m.data)) != rec.size {
			t.Fatalf("file is %d bytes after recovery, want %d", len(m.data), rec.size)
		}
		// Every indexed record must parse, in sequence, back to back.
		pos := int64(fileHeaderSize)
		for i, p := range rec.index {
			if p != pos {
				t.Fatalf("index[%d] = %d, want %d", i, p, pos)
			}
			r, n, err := parseRecord(m.data[p:])
			if err != nil || r.Offset != uint64(i) {
				t.Fatalf("record %d: %v (offset %d)", i, err, r.Offset)
			}
			pos += int64(n)
		}
		if pos != rec.size {
			t.Fatalf("records end at %d, size %d", pos, rec.size)
		}
	})
}
