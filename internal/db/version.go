package db

import (
	"sync/atomic"

	"github.com/mayank01374/lithosdb/internal/sstable"
)

type tableVersion struct {
	refs   atomic.Int64
	levels [][]*sstable.Table
}

func newTableVersion(levels [][]*sstable.Table) *tableVersion {
	v := &tableVersion{levels: cloneLevels(levels)}
	v.refs.Store(1)
	for _, level := range v.levels {
		for _, table := range level {
			table.Ref()
		}
	}
	return v
}

func (v *tableVersion) acquire() *tableVersion {
	if v != nil {
		v.refs.Add(1)
	}
	return v
}

func (v *tableVersion) release() {
	if v == nil || v.refs.Add(-1) != 0 {
		return
	}
	for _, level := range v.levels {
		for _, table := range level {
			table.Unref()
		}
	}
	v.levels = nil
}
