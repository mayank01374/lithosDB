package memtable

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"sync/atomic"

	"github.com/mayank01374/lithosdb/internal/codec"
)

const (
	maxHeight        = 20
	defaultArenaSize = 64 << 20
	minArenaSize     = 64 << 10
)

type Entry struct {
	Key   string
	Value []byte
	Type  codec.OpType
	Seq   uint64
}

type node struct {
	keyOffset uint32
	keyLen    uint32
	valOffset uint32
	valLen    uint32
	seq       uint64
	opType    codec.OpType
	height    int
	next      [maxHeight]atomic.Pointer[node]
}

type Table struct {
	arena  *Arena
	head   *node
	height atomic.Int32
	approx atomic.Int64
	count  atomic.Int64
	WALIDs []uint64
	frozen atomic.Bool
}

func New() *Table {
	return NewWithCapacity(defaultArenaSize)
}

func NewWithCapacity(size int) *Table {
	if size < minArenaSize {
		size = minArenaSize
	}
	if size > int(^uint32(0)) {
		size = int(^uint32(0))
	}
	t := &Table{arena: NewArena(uint32(size)), head: &node{height: maxHeight}}
	t.height.Store(1)
	return t
}

func NewWithWALIDs(ids ...uint64) *Table {
	t := New()
	t.WALIDs = append([]uint64(nil), ids...)
	return t
}

func NewWithCapacityAndWALIDs(size int, ids ...uint64) *Table {
	t := NewWithCapacity(size)
	t.WALIDs = append([]uint64(nil), ids...)
	return t
}

func (t *Table) Put(seq uint64, key, val []byte) {
	t.insert(seq, key, val, codec.OpPut)
}

func (t *Table) Delete(seq uint64, key []byte) {
	t.insert(seq, key, nil, codec.OpDelete)
}

func (t *Table) insert(seq uint64, key, val []byte, op codec.OpType) {
	if t.frozen.Load() {
		panic("write to frozen memtable")
	}
	keyOff, keyLen := t.arena.Put(key)
	valOff, valLen := t.arena.Put(val)
	height := skipHeight(key, seq)
	n := &node{
		keyOffset: keyOff,
		keyLen:    keyLen,
		valOffset: valOff,
		valLen:    valLen,
		seq:       seq,
		opType:    op,
		height:    height,
	}

	var prev [maxHeight]*node
	for {
		t.findSplice(key, seq, &prev)
		for level := 0; level < height; level++ {
			n.next[level].Store(prev[level].next[level].Load())
		}
		if !prev[0].next[0].CompareAndSwap(n.next[0].Load(), n) {
			continue
		}
		for level := 1; level < height; level++ {
			for !prev[level].next[level].CompareAndSwap(n.next[level].Load(), n) {
				t.findSplice(key, seq, &prev)
				n.next[level].Store(prev[level].next[level].Load())
			}
		}
		break
	}

	for {
		current := t.height.Load()
		if int32(height) <= current || t.height.CompareAndSwap(current, int32(height)) {
			break
		}
	}
	t.count.Add(1)
	t.approx.Add(int64(len(key) + len(val) + 24))
}

func (t *Table) findSplice(key []byte, seq uint64, prev *[maxHeight]*node) {
	x := t.head
	for level := maxHeight - 1; level >= 0; level-- {
		for {
			next := x.next[level].Load()
			if next == nil || t.compareNode(next, key, seq) >= 0 {
				break
			}
			x = next
		}
		prev[level] = x
	}
}

func (t *Table) compareNode(n *node, key []byte, seq uint64) int {
	cmp := bytes.Compare(t.arena.GetBytes(n.keyOffset, n.keyLen), key)
	if cmp != 0 {
		return cmp
	}
	if n.seq > seq {
		return -1
	}
	if n.seq < seq {
		return 1
	}
	return 0
}

func skipHeight(key []byte, seq uint64) int {
	h := fnv.New64a()
	_, _ = h.Write(key)
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], seq)
	_, _ = h.Write(b[:])
	v := h.Sum64()
	height := 1
	for height < maxHeight && v&3 == 0 {
		height++
		v >>= 2
	}
	return height
}

func (t *Table) Get(key []byte) (Entry, bool) {
	return t.GetAt(key, ^uint64(0))
}

func (t *Table) GetAt(key []byte, snapshotSeq uint64) (Entry, bool) {
	x := t.head
	for level := maxHeight - 1; level >= 0; level-- {
		for {
			next := x.next[level].Load()
			if next == nil {
				break
			}
			cmp := bytes.Compare(t.arena.GetBytes(next.keyOffset, next.keyLen), key)
			if cmp < 0 || (cmp == 0 && next.seq > snapshotSeq) {
				x = next
				continue
			}
			break
		}
	}
	n := x.next[0].Load()
	if n == nil || !bytes.Equal(t.arena.GetBytes(n.keyOffset, n.keyLen), key) || n.seq > snapshotSeq {
		return Entry{}, false
	}
	return t.entry(n), true
}

func (t *Table) entry(n *node) Entry {
	key := t.arena.GetBytes(n.keyOffset, n.keyLen)
	value := t.arena.GetBytes(n.valOffset, n.valLen)
	return Entry{
		Key:   string(key),
		Value: append([]byte(nil), value...),
		Type:  n.opType,
		Seq:   n.seq,
	}
}

func (t *Table) ApproxSize() int {
	return int(t.approx.Load())
}

func (t *Table) Len() int {
	return int(t.count.Load())
}

func (t *Table) Freeze() {
	t.frozen.Store(true)
}

func (t *Table) EntriesSorted() []Entry {
	out := make([]Entry, 0, t.Len())
	for n := t.head.next[0].Load(); n != nil; n = n.next[0].Load() {
		out = append(out, t.entry(n))
	}
	return out
}
