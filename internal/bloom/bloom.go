package bloom

import (
	"encoding/binary"
	"hash/fnv"
	"math"
)

type Filter struct {
	Bits   []byte
	K      uint8
	M      uint64
	source ByteReader
	offset uint64
	length uint32
}

type ByteReader interface {
	ReadByteAt(offset uint64) (byte, bool)
}

func New(expected int, fpRate float64) *Filter {
	if expected < 1 {
		expected = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	m := uint64(math.Ceil(float64(-expected) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))
	k := uint8(math.Max(1, math.Round(float64(m)/float64(expected)*math.Ln2)))
	return &Filter{Bits: make([]byte, (m+7)/8), K: k, M: m}
}

func NewMapped(m uint64, k uint8, offset uint64, length uint32, source ByteReader) *Filter {
	return &Filter{M: m, K: k, source: source, offset: offset, length: length}
}

func (f *Filter) Add(key []byte)             { f.apply(key, true) }
func (f *Filter) MayContain(key []byte) bool { return f.apply(key, false) }

func (f *Filter) apply(key []byte, set bool) bool {
	if f == nil || f.M == 0 || (len(f.Bits) == 0 && (f.source == nil || f.length == 0)) {
		return true
	}
	h1, h2 := hashes(key)
	for i := uint8(0); i < f.K; i++ {
		pos := (h1 + uint64(i)*h2) % f.M
		b, bit := pos/8, pos%8
		mask := byte(1 << bit)
		if set {
			if int(b) >= len(f.Bits) {
				return false
			}
			f.Bits[b] |= mask
		} else {
			var value byte
			if len(f.Bits) > 0 {
				if int(b) >= len(f.Bits) {
					return false
				}
				value = f.Bits[b]
			} else {
				if b >= uint64(f.length) {
					return false
				}
				var ok bool
				value, ok = f.source.ReadByteAt(f.offset + b)
				if !ok {
					return false
				}
			}
			if value&mask == 0 {
				return false
			}
		}
	}
	return true
}

func hashes(key []byte) (uint64, uint64) {
	h := fnv.New64a()
	_, _ = h.Write(key)
	h1 := h.Sum64()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], h1^0x9e3779b97f4a7c15)
	h = fnv.New64a()
	_, _ = h.Write(buf[:])
	_, _ = h.Write(key)
	h2 := h.Sum64()
	if h2 == 0 {
		h2 = 0x517cc1b727220a95
	}
	return h1, h2
}
