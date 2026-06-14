package memtable

import "sync/atomic"

type Arena struct {
	buf    []byte
	offset atomic.Uint32
}

func NewArena(size uint32) *Arena {
	if size == 0 {
		size = 1
	}
	return &Arena{buf: make([]byte, size)}
}

func (a *Arena) Allocate(size uint32) uint32 {
	if size == 0 {
		return 0
	}
	off := a.offset.Add(size)
	if off < size || off > uint32(len(a.buf)) {
		panic("memtable arena exhausted")
	}
	return off - size
}

func (a *Arena) Put(data []byte) (uint32, uint32) {
	if len(data) == 0 {
		return 0, 0
	}
	off := a.Allocate(uint32(len(data)))
	copy(a.GetBytes(off, uint32(len(data))), data)
	return off, uint32(len(data))
}

func (a *Arena) GetBytes(offset, length uint32) []byte {
	return a.buf[offset : offset+length]
}
