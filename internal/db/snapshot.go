package db

import (
	"errors"
	"sort"

	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/memtable"
	"github.com/mayank01374/lithosdb/internal/sstable"
)

type Snapshot struct {
	seq     uint64
	active  *memtable.Table
	imm     []*memtable.Table
	levels  [][]*sstable.Table
	version *tableVersion
}

func (s *Snapshot) Get(key []byte) ([]byte, error) {
	if e, ok := s.active.GetAt(key, s.seq); ok && e.Seq <= s.seq {
		return entryValue(e.Type, e.Value)
	}
	for i := len(s.imm) - 1; i >= 0; i-- {
		if e, ok := s.imm[i].GetAt(key, s.seq); ok && e.Seq <= s.seq {
			return entryValue(e.Type, e.Value)
		}
	}
	for l, tables := range s.levels {
		if l == 0 {
			sort.Slice(tables, func(i, j int) bool { return tables[i].ID > tables[j].ID })
		}
		for _, t := range tables {
			e, err := t.GetAt(key, s.seq)
			if err == nil && e.Seq <= s.seq {
				if e.Type == codec.OpDelete {
					return nil, ErrNotFound
				}
				return append([]byte(nil), e.Value...), nil
			}
			if err != nil && !errors.Is(err, sstable.ErrNotFound) {
				return nil, err
			}
		}
	}
	return nil, ErrNotFound
}

func (s *Snapshot) Close() error {
	if s.version != nil {
		s.version.release()
		s.version = nil
		s.levels = nil
	}
	return nil
}
