package manifest

import (
	"sync"
	"sync/atomic"
)

type Version struct {
	Refs     atomic.Int32
	Tables   [][]*TableMeta
	ID       uint64
	obsolete []uint64
}

func NewVersion(id uint64, levels int) *Version {
	v := &Version{ID: id, Tables: make([][]*TableMeta, levels)}
	v.Refs.Store(1)
	return v
}

func (v *Version) IncRef() {
	v.Refs.Add(1)
}

func (v *Version) DecRef(cleanup func([]uint64)) {
	if v.Refs.Add(-1) != 0 || cleanup == nil {
		return
	}
	cleanup(v.obsolete)
}

type VersionSet struct {
	mu        sync.Mutex
	Current   *Version
	Versions  map[uint64]*Version
	NextVerID uint64
	cleanup   func([]uint64)
}

func NewVersionSet(cleanup func([]uint64)) *VersionSet {
	return &VersionSet{
		Versions:  make(map[uint64]*Version),
		NextVerID: 1,
		cleanup:   cleanup,
	}
}

func (vs *VersionSet) Append(v *Version) {
	vs.mu.Lock()
	old := vs.Current
	if old != nil {
		live := make(map[uint64]struct{})
		for _, level := range v.Tables {
			for _, table := range level {
				if table != nil {
					live[table.ID] = struct{}{}
				}
			}
		}
		for _, level := range old.Tables {
			for _, table := range level {
				if table != nil {
					if _, ok := live[table.ID]; !ok {
						old.obsolete = append(old.obsolete, table.ID)
					}
				}
			}
		}
	}
	vs.Current = v
	vs.Versions[v.ID] = v
	if v.ID >= vs.NextVerID {
		vs.NextVerID = v.ID + 1
	}
	vs.mu.Unlock()
	if old != nil {
		old.DecRef(vs.cleanup)
	}
}

func (vs *VersionSet) AcquireCurrent() *Version {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if vs.Current != nil {
		vs.Current.IncRef()
	}
	return vs.Current
}
