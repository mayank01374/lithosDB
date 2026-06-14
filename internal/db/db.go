package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/manifest"
	"github.com/mayank01374/lithosdb/internal/memtable"
	"github.com/mayank01374/lithosdb/internal/sstable"
	"github.com/mayank01374/lithosdb/internal/wal"
)

var ErrNotFound = errors.New("key not found")
var ErrClosed = errors.New("database is closed")

const maxWriteBatch = 1024

type writeRequest struct {
	op    codec.OpType
	key   []byte
	value []byte
	done  chan error
}

type DB struct {
	opt       Options
	wal       *wal.WAL
	mf        *manifest.Manifest
	active    *memtable.Table
	imm       []*memtable.Table
	levels    [][]*sstable.Table
	version   *tableVersion
	cache     *ShardedCache
	seq       atomic.Uint64
	mu        sync.RWMutex
	writeMu   sync.Mutex
	closeMu   sync.RWMutex
	closed    bool
	flushMu   sync.Mutex
	compactMu sync.Mutex
	writeCh   chan writeRequest
	flushCh   chan *memtable.Table
	compactCh chan struct{}
	closeCh   chan struct{}
	writeWG   sync.WaitGroup
	wg        sync.WaitGroup
}

func Open(opt Options) (*DB, error) {
	if opt.Dir == "" {
		return nil, errors.New("Dir is required")
	}
	if opt.MemTableBytes <= 0 {
		opt.MemTableBytes = 64 << 20
	}
	if opt.BloomFalsePositive <= 0 {
		opt.BloomFalsePositive = 0.01
	}
	if opt.L0CompactionTrigger <= 0 {
		opt.L0CompactionTrigger = 4
	}
	if opt.L1MaxBytes <= 0 {
		opt.L1MaxBytes = 64 << 20
	}
	if opt.MaxLevel <= 0 {
		opt.MaxLevel = 4
	}
	if opt.FlushInterval <= 0 {
		opt.FlushInterval = 2 * time.Second
	}
	if opt.SSTableBlockBytes <= 0 {
		opt.SSTableBlockBytes = 4 << 10
	}
	if opt.SSTableMaxBytes <= 0 {
		opt.SSTableMaxBytes = 64 << 20
	}
	if opt.BlockCacheBytes < 0 {
		opt.BlockCacheBytes = 0
	} else if opt.BlockCacheBytes == 0 {
		opt.BlockCacheBytes = 64 << 20
	}
	if opt.BlockCacheShards <= 0 {
		opt.BlockCacheShards = 16
	}
	if opt.L0SoftLimit <= 0 {
		opt.L0SoftLimit = 8
	}
	if opt.L0HardLimit <= opt.L0SoftLimit {
		opt.L0HardLimit = opt.L0SoftLimit + 4
	}
	if opt.WriteStallBase <= 0 {
		opt.WriteStallBase = time.Millisecond
	}
	if opt.WriteStallMax <= 0 {
		opt.WriteStallMax = 250 * time.Millisecond
	}
	if err := os.MkdirAll(opt.Dir, 0755); err != nil {
		return nil, err
	}
	mf, err := manifest.Open(opt.Dir)
	if err != nil {
		return nil, err
	}
	d := &DB{opt: opt, mf: mf, levels: make([][]*sstable.Table, opt.MaxLevel+1), cache: NewShardedCache(opt.BlockCacheBytes, opt.BlockCacheShards), writeCh: make(chan writeRequest, 4096), flushCh: make(chan *memtable.Table, 8), compactCh: make(chan struct{}, 1), closeCh: make(chan struct{})}
	for _, tm := range mf.State.Tables {
		t, err := sstable.Open(filepath.Join(opt.Dir, tm.File), tm.ID, tm.Level)
		if err != nil {
			return nil, err
		}
		if tm.Level > opt.MaxLevel {
			_ = t.Close()
			continue
		}
		t.SetBlockCache(d.cache)
		d.levels[tm.Level] = append(d.levels[tm.Level], t)
	}
	for l := range d.levels {
		sortTables(d.levels[l])
	}
	if err := wal.RemoveThrough(opt.Dir, mf.State.LastFlushedWALID); err != nil {
		return nil, err
	}
	walIDs, err := wal.ExistingIDs(opt.Dir)
	if err != nil {
		return nil, err
	}
	nextWalID := mf.State.LastFlushedWALID + 1
	if nextWalID == 0 {
		nextWalID = 1
	}
	if len(walIDs) > 0 {
		candidate := walIDs[len(walIDs)-1] + 1
		if candidate > nextWalID {
			nextWalID = candidate
		}
	}
	d.version = newTableVersion(d.levels)
	d.active = memtable.NewWithCapacityAndWALIDs(memtableArenaSize(opt.MemTableBytes), append(walIDs, nextWalID)...)
	w, err := wal.Open(opt.Dir, nextWalID)
	if err != nil {
		return nil, err
	}
	d.wal = w
	maxSeq, err := wal.Replay(opt.Dir, func(r codec.Record) error {
		if r.Type == codec.OpPut {
			d.active.Put(r.Seq, r.Key, r.Value)
		} else {
			d.active.Delete(r.Seq, r.Key)
		}
		return nil
	})
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	if mf.State.LastSeq > maxSeq {
		maxSeq = mf.State.LastSeq
	}
	d.seq.Store(maxSeq)
	d.writeWG.Add(1)
	go d.writeWorker()
	if opt.BackgroundCompaction {
		d.wg.Add(2)
		go d.flushWorker()
		go d.compactionWorker()
	}
	return d, nil
}

func (d *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return errors.New("empty keys are not allowed")
	}
	return d.submitWrite(codec.OpPut, key, value)
}

func (d *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return errors.New("empty keys are not allowed")
	}
	return d.submitWrite(codec.OpDelete, key, nil)
}

func (d *DB) submitWrite(op codec.OpType, key, value []byte) error {
	d.maybeStallWrites()
	req := writeRequest{op: op, key: key, value: value, done: make(chan error, 1)}
	d.closeMu.RLock()
	defer d.closeMu.RUnlock()
	if d.closed {
		return ErrClosed
	}
	d.writeCh <- req
	return <-req.done
}

func (d *DB) writeWorker() {
	defer d.writeWG.Done()
	batch := make([]writeRequest, 0, maxWriteBatch)
	records := make([]codec.Record, 0, maxWriteBatch)
	for first := range d.writeCh {
		batch = append(batch[:0], first)
		channelClosed := false
		for len(batch) < maxWriteBatch {
			select {
			case req, ok := <-d.writeCh:
				if !ok {
					channelClosed = true
					goto WRITE
				}
				batch = append(batch, req)
			default:
				goto WRITE
			}
		}
	WRITE:
		records = records[:0]
		for _, req := range batch {
			records = append(records, codec.Record{
				Seq:   d.seq.Add(1),
				Type:  req.op,
				Key:   req.key,
				Value: req.value,
			})
		}

		d.writeMu.Lock()
		err := d.wal.AppendBatch(records, d.opt.SyncWrites)
		var mt *memtable.Table
		if err == nil {
			d.mu.Lock()
			for i, req := range batch {
				record := records[i]
				if req.op == codec.OpPut {
					d.active.Put(record.Seq, req.key, req.value)
				} else {
					d.active.Delete(record.Seq, req.key)
				}
			}
			if d.active.ApproxSize() >= d.opt.MemTableBytes {
				mt = d.rotateLocked()
			}
			d.mu.Unlock()
			d.mf.SetLastSeq(records[len(records)-1].Seq)
		}
		d.writeMu.Unlock()

		if mt != nil {
			d.enqueueFlush(mt)
		}
		for _, req := range batch {
			req.done <- err
		}
		if channelClosed {
			return
		}
	}
}

func (d *DB) maybeStallWrites() {
	d.mu.RLock()
	pressure := len(d.imm)
	if len(d.levels) > 0 {
		pressure += len(d.levels[0])
	}
	d.mu.RUnlock()
	if delay := writeStallDuration(pressure, d.opt); delay > 0 {
		time.Sleep(delay)
	}
}

func writeStallDuration(pressure int, opt Options) time.Duration {
	if pressure <= opt.L0SoftLimit {
		return 0
	}
	steps := pressure - opt.L0SoftLimit - 1
	if steps > opt.L0HardLimit-opt.L0SoftLimit {
		steps = opt.L0HardLimit - opt.L0SoftLimit
	}
	delay := opt.WriteStallBase
	for i := 0; i < steps && delay < opt.WriteStallMax; i++ {
		if delay > opt.WriteStallMax/2 {
			return opt.WriteStallMax
		}
		delay *= 2
	}
	if delay > opt.WriteStallMax {
		return opt.WriteStallMax
	}
	return delay
}

func (d *DB) Get(key []byte) ([]byte, error) {
	d.mu.RLock()
	if e, ok := d.active.GetAt(key, ^uint64(0)); ok {
		d.mu.RUnlock()
		return entryValue(e.Type, e.Value)
	}
	ims := append([]*memtable.Table(nil), d.imm...)
	version := d.version.acquire()
	d.mu.RUnlock()
	defer version.release()
	for i := len(ims) - 1; i >= 0; i-- {
		if e, ok := ims[i].GetAt(key, ^uint64(0)); ok {
			return entryValue(e.Type, e.Value)
		}
	}
	for l, tables := range version.levels {
		if l == 0 {
			sort.Slice(tables, func(i, j int) bool { return tables[i].ID > tables[j].ID })
		}
		for _, t := range tables {
			e, err := t.GetAt(key, ^uint64(0))
			if err == nil {
				if e.Type == codec.OpDelete {
					return nil, ErrNotFound
				}
				return append([]byte(nil), e.Value...), nil
			}
			if !errors.Is(err, sstable.ErrNotFound) {
				return nil, err
			}
		}
	}
	return nil, ErrNotFound
}

func (d *DB) Flush() error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	d.mu.Lock()
	if d.active.Len() == 0 {
		d.mu.Unlock()
		return d.wal.Sync()
	}
	mt := d.rotateLocked()
	d.mu.Unlock()
	return d.flushMemtable(mt)
}

func (d *DB) Close() error {
	d.closeMu.Lock()
	if d.closed {
		d.closeMu.Unlock()
		return nil
	}
	d.closed = true
	close(d.writeCh)
	d.closeMu.Unlock()
	d.writeWG.Wait()

	flushErr := d.Flush()
	close(d.closeCh)
	d.wg.Wait()
	if err := d.mf.Save(); err != nil {
		return err
	}
	err := flushErr
	for _, lvl := range d.levels {
		for _, t := range lvl {
			if e := t.Close(); e != nil && err == nil {
				err = e
			}
		}
	}
	d.version.release()
	if e := d.wal.Close(); e != nil && err == nil {
		err = e
	}
	return err
}

func (d *DB) rotateLocked() *memtable.Table {
	old := d.active
	old.Freeze()
	d.imm = append(d.imm, old)
	newID := d.wal.ID() + 1
	oldWAL := d.wal
	_ = oldWAL.Close()
	newWAL, err := wal.Open(d.opt.Dir, newID)
	if err != nil {
		return old
	}
	d.wal = newWAL
	d.active = memtable.NewWithCapacityAndWALIDs(memtableArenaSize(d.opt.MemTableBytes), newID)
	return old
}

func (d *DB) enqueueFlush(mt *memtable.Table) {
	if !d.opt.BackgroundCompaction {
		_ = d.flushMemtable(mt)
		return
	}
	d.flushCh <- mt
}

func (d *DB) flushWorker() {
	defer d.wg.Done()
	ticker := time.NewTicker(d.opt.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case mt := <-d.flushCh:
			_ = d.flushMemtable(mt)
		case <-ticker.C:
			_ = d.Flush()
		case <-d.closeCh:
			return
		}
	}
}

func (d *DB) flushMemtable(mt *memtable.Table) error {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()
	entries := mt.EntriesSorted()
	if len(entries) == 0 {
		return nil
	}
	id := d.mf.AllocateID()
	t, err := sstable.Build(d.opt.Dir, 0, id, entries, d.opt.BloomFalsePositive)
	if err != nil {
		return err
	}
	d.mu.RLock()
	lastFlushedWALID := d.lastFlushedWALIDAfter(mt)
	d.mu.RUnlock()
	if err := d.mf.AddTableSeqAndWAL(tableMeta(t), d.seq.Load(), lastFlushedWALID); err != nil {
		_ = t.Close()
		return err
	}
	t.SetBlockCache(d.cache)
	d.mu.Lock()
	oldVersion := d.version
	d.levels[0] = append(d.levels[0], t)
	sortTables(d.levels[0])
	d.version = newTableVersion(d.levels)
	for i, x := range d.imm {
		if x == mt {
			d.imm = append(d.imm[:i], d.imm[i+1:]...)
			break
		}
	}
	d.mu.Unlock()
	oldVersion.release()
	_ = wal.RemoveThrough(d.opt.Dir, lastFlushedWALID)
	d.signalCompaction()
	return nil
}

func (d *DB) lastFlushedWALIDAfter(flushed *memtable.Table) uint64 {
	currentID := d.wal.ID()
	if currentID == 0 {
		return 0
	}
	last := currentID - 1
	for _, table := range d.imm {
		if table == flushed {
			continue
		}
		for _, id := range table.WALIDs {
			if id > 0 && id <= last {
				last = id - 1
			}
		}
	}
	return last
}

func (d *DB) signalCompaction() {
	select {
	case d.compactCh <- struct{}{}:
	default:
	}
}

func (d *DB) compactionWorker() {
	defer d.wg.Done()
	for {
		select {
		case <-d.compactCh:
			for {
				compacted, err := d.Compact()
				if err != nil || !compacted {
					break
				}
				select {
				case <-d.closeCh:
					return
				default:
				}
			}
		case <-d.closeCh:
			return
		}
	}
}

func (d *DB) Compact() (bool, error) {
	d.mu.RLock()
	bestLevel := -1
	bestScore := 0.0
	if len(d.levels) > 1 {
		bestScore = float64(len(d.levels[0])) / float64(d.opt.L0CompactionTrigger)
		if bestScore >= 1 {
			bestLevel = 0
		}
	}
	for level := 1; level < len(d.levels)-1 && level < d.opt.MaxLevel; level++ {
		totalBytes, err := levelTotalBytes(d.levels[level])
		if err != nil {
			d.mu.RUnlock()
			return false, err
		}
		maxBytes := d.levelMaxBytes(level)
		score := float64(totalBytes) / float64(maxBytes)
		if score >= 1 && (bestLevel < 0 || score > bestScore) {
			bestLevel = level
			bestScore = score
		}
	}
	d.mu.RUnlock()
	if bestLevel < 0 {
		return false, nil
	}
	if err := d.compactLevel(bestLevel); err != nil {
		return false, err
	}
	return true, nil
}

func levelTotalBytes(tables []*sstable.Table) (int64, error) {
	var total int64
	for _, table := range tables {
		info, err := os.Stat(table.Path)
		if err != nil {
			return 0, err
		}
		size := info.Size()
		if size > maxInt64-total {
			return maxInt64, nil
		}
		total += size
	}
	return total, nil
}

func (d *DB) levelMaxBytes(level int) int64 {
	maxBytes := d.opt.L1MaxBytes
	for current := 1; current < level; current++ {
		if maxBytes > maxInt64/10 {
			return maxInt64
		}
		maxBytes *= 10
	}
	return maxBytes
}

func (d *DB) compactLevel(level int) error {
	d.compactMu.Lock()
	defer d.compactMu.Unlock()
	if level >= d.opt.MaxLevel {
		return nil
	}
	d.mu.RLock()
	source := selectCompactionSource(d.levels[level], d.levels[level+1], level)
	var overlaps []*sstable.Table
	if source != nil {
		overlaps = overlappingTables(d.levels[level+1], source.MinKey, source.MaxKey)
	}
	d.mu.RUnlock()
	if source == nil {
		return nil
	}

	allTables := append([]*sstable.Table{source}, overlaps...)
	streams := make([]kvStream, 0, len(allTables))
	for _, t := range allTables {
		streams = append(streams, t.NewIterator())
	}
	mi := newRawMergeIterator(streams)
	defer mi.Close()

	outputs, err := sstable.BuildBoundedFromIterator(
		d.opt.Dir,
		level+1,
		d.mf.AllocateID,
		mi,
		d.opt.BloomFalsePositive,
		d.opt.SSTableBlockBytes,
		d.opt.SSTableMaxBytes,
	)
	if err != nil {
		if err.Error() == "cannot build empty sstable" {
			return nil
		}
		return err
	}

	remove := make(map[uint64]bool, len(allTables))
	for _, t := range allTables {
		remove[t.ID] = true
	}
	add := make([]manifest.TableMeta, 0, len(outputs))
	for _, table := range outputs {
		add = append(add, tableMeta(table))
	}
	if err := d.mf.ReplaceTablesAndSeq(add, remove, d.seq.Load()); err != nil {
		for _, table := range outputs {
			_ = table.Close()
			_ = os.Remove(table.Path)
		}
		return err
	}
	for _, table := range outputs {
		table.SetBlockCache(d.cache)
	}
	d.mu.Lock()
	oldVersion := d.version
	d.levels[level] = filterTables(d.levels[level], remove)
	d.levels[level+1] = filterTables(d.levels[level+1], remove)
	d.levels[level+1] = append(d.levels[level+1], outputs...)
	sortTables(d.levels[level+1])
	d.version = newTableVersion(d.levels)
	for _, table := range allTables {
		table.MarkObsolete()
	}
	d.mu.Unlock()
	oldVersion.release()
	d.signalCompaction()
	return nil
}

func selectCompactionSource(tables, nextLevel []*sstable.Table, level int) *sstable.Table {
	if len(tables) == 0 {
		return nil
	}
	if level == 0 {
		return tables[len(tables)-1]
	}
	best := tables[0]
	bestOverlap := overlapBytes(best, nextLevel)
	for _, table := range tables[1:] {
		overlap := overlapBytes(table, nextLevel)
		if overlap < bestOverlap || (overlap == bestOverlap && table.ID < best.ID) {
			best = table
			bestOverlap = overlap
		}
	}
	return best
}

func overlapBytes(source *sstable.Table, tables []*sstable.Table) int64 {
	var total int64
	for _, table := range tables {
		if table.MaxKey < source.MinKey || table.MinKey > source.MaxKey {
			continue
		}
		info, err := os.Stat(table.Path)
		size := int64(table.Count)
		if err == nil {
			size = info.Size()
		}
		if size > maxInt64-total {
			return maxInt64
		}
		total += size
	}
	return total
}

func overlappingTables(tables []*sstable.Table, minKey, maxKey string) []*sstable.Table {
	out := make([]*sstable.Table, 0)
	for _, table := range tables {
		if table.MaxKey < minKey || table.MinKey > maxKey {
			continue
		}
		out = append(out, table)
	}
	return out
}

func (d *DB) Snapshot() *Snapshot {
	d.mu.RLock()
	defer d.mu.RUnlock()
	version := d.version.acquire()
	return &Snapshot{seq: d.seq.Load(), active: d.active, imm: append([]*memtable.Table(nil), d.imm...), levels: version.levels, version: version}
}

func entryValue(tp codec.OpType, v []byte) ([]byte, error) {
	if tp == codec.OpDelete {
		return nil, ErrNotFound
	}
	return append([]byte(nil), v...), nil
}
func cloneLevels(in [][]*sstable.Table) [][]*sstable.Table {
	out := make([][]*sstable.Table, len(in))
	for i := range in {
		out[i] = append([]*sstable.Table(nil), in[i]...)
	}
	return out
}
func sortTables(t []*sstable.Table) {
	sort.Slice(t, func(i, j int) bool {
		if t[i].Level == 0 {
			return t[i].ID > t[j].ID
		}
		return t[i].MinKey < t[j].MinKey
	})
}
func filterTables(ts []*sstable.Table, remove map[uint64]bool) []*sstable.Table {
	out := ts[:0]
	for _, t := range ts {
		if !remove[t.ID] {
			out = append(out, t)
		}
	}
	return out
}
func tableMeta(t *sstable.Table) manifest.TableMeta {
	return manifest.TableMeta{ID: t.ID, Level: t.Level, File: filepath.Base(t.Path), MinKey: t.MinKey, MaxKey: t.MaxKey, Count: t.Count}
}

func (d *DB) Stats() map[string]any {
	d.mu.RLock()
	defer d.mu.RUnlock()
	lv := map[int]int{}
	sstableCount := 0
	sstableEntries := uint64(0)
	for i, t := range d.levels {
		lv[i] = len(t)
		sstableCount += len(t)
		for _, table := range t {
			sstableEntries += table.Count
		}
	}
	immutableEntries := 0
	for _, table := range d.imm {
		immutableEntries += table.Len()
	}
	return map[string]any{
		"seq":                        d.seq.Load(),
		"mutable_memtable_entries":   d.active.Len(),
		"immutable_memtables":        len(d.imm),
		"immutable_memtable_entries": immutableEntries,
		"sstable_count":              sstableCount,
		"sstable_entries":            sstableEntries,
		"levels":                     lv,
	}
}

func (d *DB) NewIterator() (*Iterator, error) {
	snap := d.Snapshot()
	return &Iterator{mi: newMergeIterator(streamsFromSnapshot(snap), snap.seq), snapshot: snap}, nil
}

func memtableArenaSize(limit int) int {
	if limit <= 0 {
		return 64 << 20
	}
	if limit > int(^uint32(0))/2 {
		return int(^uint32(0))
	}
	return limit * 2
}

const maxInt64 = int64(^uint64(0) >> 1)

func Destroy(dir string) error {
	if dir == "" {
		return fmt.Errorf("empty dir")
	}
	return os.RemoveAll(dir)
}
