package db

import (
	"bytes"
	"container/heap"
	"errors"

	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/memtable"
	"github.com/mayank01374/lithosdb/internal/sstable"
)

type Iterator struct {
	mi       *mergeIterator
	cur      memtable.Entry
	err      error
	snapshot *Snapshot
}

func (it *Iterator) Next() bool {
	if it.err != nil || it.mi == nil {
		return false
	}
	for it.mi.Next() {
		e := it.mi.Entry()
		if e.Type == codec.OpDelete {
			continue
		}
		it.cur = memtable.Entry{Key: string(e.Key), Value: e.Value, Type: e.Type, Seq: e.Seq}
		return true
	}
	it.err = it.mi.Err()
	return false
}
func (it *Iterator) Key() []byte {
	if it.mi == nil {
		return nil
	}
	return []byte(it.cur.Key)
}
func (it *Iterator) Value() []byte {
	if it.mi == nil {
		return nil
	}
	return append([]byte(nil), it.cur.Value...)
}
func (it *Iterator) Err() error { return it.err }
func (it *Iterator) Close() error {
	if it.mi == nil {
		return nil
	}
	err := it.mi.Close()
	it.mi = nil
	if it.snapshot != nil {
		if closeErr := it.snapshot.Close(); err == nil {
			err = closeErr
		}
		it.snapshot = nil
	}
	return err
}

type kvStream interface {
	Next() bool
	Entry() sstable.Entry
	Err() error
	Close() error
}

type memIter struct {
	items []memtable.Entry
	idx   int
}

func newMemIter(mt *memtable.Table) *memIter { return &memIter{items: mt.EntriesSorted(), idx: -1} }
func (it *memIter) Next() bool               { it.idx++; return it.idx < len(it.items) }
func (it *memIter) Entry() sstable.Entry {
	e := it.items[it.idx]
	return sstable.Entry{Key: []byte(e.Key), Value: e.Value, Type: e.Type, Seq: e.Seq}
}
func (it *memIter) Err() error   { return nil }
func (it *memIter) Close() error { it.items = nil; return nil }

type heapItem struct {
	src int
	e   sstable.Entry
}
type streamHeap []heapItem

func (h streamHeap) Len() int { return len(h) }
func (h streamHeap) Less(i, j int) bool {
	c := bytes.Compare(h[i].e.Key, h[j].e.Key)
	if c != 0 {
		return c < 0
	}
	return h[i].e.Seq > h[j].e.Seq
}
func (h streamHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *streamHeap) Push(x any)   { *h = append(*h, x.(heapItem)) }
func (h *streamHeap) Pop() any     { old := *h; n := len(old); x := old[n-1]; *h = old[:n-1]; return x }

type mergeIterator struct {
	streams     []kvStream
	h           streamHeap
	cur         sstable.Entry
	err         error
	snapshotSeq uint64
}

func newMergeIterator(streams []kvStream, snapshotSeq uint64) *mergeIterator {
	mi := &mergeIterator{streams: streams, snapshotSeq: snapshotSeq}
	for i, s := range streams {
		if s.Next() {
			heap.Push(&mi.h, heapItem{src: i, e: s.Entry()})
		} else if err := s.Err(); err != nil && mi.err == nil {
			mi.err = err
		}
	}
	heap.Init(&mi.h)
	return mi
}

func (mi *mergeIterator) Next() bool {
	if mi.err != nil {
		return false
	}
	for mi.h.Len() > 0 {
		first := heap.Pop(&mi.h).(heapItem)
		key := append([]byte(nil), first.e.Key...)
		var best sstable.Entry
		found := false
		group := []heapItem{first}
		for mi.h.Len() > 0 && bytes.Equal(mi.h[0].e.Key, key) {
			group = append(group, heap.Pop(&mi.h).(heapItem))
		}
		for len(group) > 0 {
			nextGroup := group[:0]
			for _, item := range group {
				if item.e.Seq <= mi.snapshotSeq && (!found || item.e.Seq > best.Seq) {
					best = item.e
					found = true
				}
				s := mi.streams[item.src]
				if s.Next() {
					ne := s.Entry()
					if bytes.Equal(ne.Key, key) {
						nextGroup = append(nextGroup, heapItem{src: item.src, e: ne})
					} else {
						heap.Push(&mi.h, heapItem{src: item.src, e: ne})
					}
				} else if err := s.Err(); err != nil && mi.err == nil {
					mi.err = err
				}
			}
			if mi.err != nil {
				return false
			}
			group = nextGroup
		}
		if found {
			mi.cur = best
			return true
		}
	}
	return false
}
func (mi *mergeIterator) Entry() sstable.Entry { return mi.cur }
func (mi *mergeIterator) Err() error           { return mi.err }
func (mi *mergeIterator) Close() error {
	var out error
	for _, s := range mi.streams {
		if err := s.Close(); err != nil && out == nil {
			out = err
		}
	}
	mi.streams = nil
	mi.h = nil
	return out
}

type rawMergeIterator struct {
	streams  []kvStream
	h        streamHeap
	cur      sstable.Entry
	err      error
	lastSeq  uint64
	lastKey  []byte
	haveLast bool
}

func newRawMergeIterator(streams []kvStream) *rawMergeIterator {
	ri := &rawMergeIterator{streams: streams}
	for i, s := range streams {
		if s.Next() {
			heap.Push(&ri.h, heapItem{src: i, e: s.Entry()})
		} else if err := s.Err(); err != nil && ri.err == nil {
			ri.err = err
		}
	}
	heap.Init(&ri.h)
	return ri
}
func (ri *rawMergeIterator) Next() bool {
	if ri.err != nil {
		return false
	}
	for ri.h.Len() > 0 {
		item := heap.Pop(&ri.h).(heapItem)
		e := item.e
		s := ri.streams[item.src]
		if s.Next() {
			heap.Push(&ri.h, heapItem{src: item.src, e: s.Entry()})
		} else if err := s.Err(); err != nil && ri.err == nil {
			ri.err = err
			return false
		}
		if ri.haveLast && bytes.Equal(ri.lastKey, e.Key) && ri.lastSeq == e.Seq {
			continue
		}
		ri.cur = e
		ri.lastKey = append(ri.lastKey[:0], e.Key...)
		ri.lastSeq = e.Seq
		ri.haveLast = true
		return true
	}
	return false
}
func (ri *rawMergeIterator) Entry() sstable.Entry { return ri.cur }
func (ri *rawMergeIterator) Err() error           { return ri.err }
func (ri *rawMergeIterator) Close() error {
	var out error
	for _, s := range ri.streams {
		if err := s.Close(); err != nil && out == nil {
			out = err
		}
	}
	ri.streams = nil
	ri.h = nil
	return out
}

func streamsFromSnapshot(s *Snapshot) []kvStream {
	streams := make([]kvStream, 0, 1+len(s.imm)+8)
	streams = append(streams, newMemIter(s.active))
	for i := len(s.imm) - 1; i >= 0; i-- {
		streams = append(streams, newMemIter(s.imm[i]))
	}
	for _, lvl := range s.levels {
		for _, t := range lvl {
			streams = append(streams, t.NewIterator())
		}
	}
	return streams
}

func closeAll(streams []kvStream) error {
	var out error
	for _, s := range streams {
		if err := s.Close(); err != nil && out == nil {
			out = err
		}
	}
	return out
}
func ignoreNotExist(err error) error {
	if errors.Is(err, ErrNotFound) || errors.Is(err, sstable.ErrNotFound) {
		return nil
	}
	return err
}
