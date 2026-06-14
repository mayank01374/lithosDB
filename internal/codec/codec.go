package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

var ErrCorruptRecord = errors.New("corrupt record")
var ErrPartialRecord = errors.New("partial record")

const HeaderSize = 4 + 8 + 1 + 4 + 4

type OpType byte

const (
	OpPut    OpType = 1
	OpDelete OpType = 2
)

type Record struct {
	Seq   uint64
	Type  OpType
	Key   []byte
	Value []byte
}

func EncodeRecord(w io.Writer, r Record) (int, error) {
	total := HeaderSize + len(r.Key) + len(r.Value)
	buf := make([]byte, total)
	binary.LittleEndian.PutUint64(buf[4:12], r.Seq)
	buf[12] = byte(r.Type)
	binary.LittleEndian.PutUint32(buf[13:17], uint32(len(r.Key)))
	binary.LittleEndian.PutUint32(buf[17:21], uint32(len(r.Value)))
	copy(buf[HeaderSize:], r.Key)
	copy(buf[HeaderSize+len(r.Key):], r.Value)
	crc := crc32.ChecksumIEEE(buf[4:])
	binary.LittleEndian.PutUint32(buf[:4], crc)
	n, err := w.Write(buf)
	return n, err
}

func DecodeRecord(r io.Reader) (Record, int, error) {
	hdr := make([]byte, HeaderSize)
	n, err := io.ReadFull(r, hdr)
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return Record{}, n, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Record{}, n, ErrPartialRecord
		}
		return Record{}, n, err
	}
	keyLen := binary.LittleEndian.Uint32(hdr[13:17])
	valLen := binary.LittleEndian.Uint32(hdr[17:21])
	if keyLen > 1<<30 || valLen > 1<<30 {
		return Record{}, n, ErrCorruptRecord
	}
	payload := make([]byte, int(keyLen)+int(valLen))
	m, err := io.ReadFull(r, payload)
	n += m
	if err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Record{}, n, ErrPartialRecord
		}
		return Record{}, n, err
	}
	got := binary.LittleEndian.Uint32(hdr[:4])
	crcBuf := append(hdr[4:], payload...)
	if crc32.ChecksumIEEE(crcBuf) != got {
		return Record{}, n, ErrCorruptRecord
	}
	rec := Record{
		Seq:   binary.LittleEndian.Uint64(hdr[4:12]),
		Type:  OpType(hdr[12]),
		Key:   append([]byte(nil), payload[:keyLen]...),
		Value: append([]byte(nil), payload[keyLen:]...),
	}
	if rec.Type != OpPut && rec.Type != OpDelete {
		return Record{}, n, ErrCorruptRecord
	}
	return rec, n, nil
}
