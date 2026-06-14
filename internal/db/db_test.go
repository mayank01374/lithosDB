package db

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/sstable"
	"github.com/mayank01374/lithosdb/internal/wal"
)

func TestPutGetDeleteRecover(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 512
	opt.SyncWrites = true
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, _ := d.Get([]byte("a")); string(v) != "1" {
		t.Fatalf("got %q", v)
	}
	if err := d.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Get([]byte("a")); err != ErrNotFound {
		t.Fatalf("expected not found, got %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Get([]byte("a")); err != ErrNotFound {
		t.Fatalf("delete not recovered: %v", err)
	}
	if v, _ := d.Get([]byte("b")); string(v) != "2" {
		t.Fatalf("got %q", v)
	}
}

func TestTenThousandKeysSurviveReopenAndCompaction(t *testing.T) {
	const keyCount = 10_000

	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.SyncWrites = false
	opt.MemTableBytes = 128 << 10

	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < keyCount; i++ {
		key := []byte(fmt.Sprintf("key-%05d", i))
		value := []byte(fmt.Sprintf("value-%05d", i))
		if err := d.Put(key, value); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	verifyTenThousandKeys(t, d, keyCount)

	for {
		d.mu.RLock()
		l0Tables := len(d.levels[0])
		d.mu.RUnlock()
		if l0Tables == 0 {
			break
		}
		if err := d.compactLevel(0); err != nil {
			t.Fatalf("compact L0 with %d tables remaining: %v", l0Tables, err)
		}
	}
	verifyTenThousandKeys(t, d, keyCount)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	verifyTenThousandKeys(t, d, keyCount)
}

func verifyTenThousandKeys(t *testing.T, d *DB, keyCount int) {
	t.Helper()
	for i := 0; i < keyCount; i++ {
		key := []byte(fmt.Sprintf("key-%05d", i))
		want := fmt.Sprintf("value-%05d", i)
		value, err := d.Get(key)
		if err != nil {
			t.Fatalf("get %q: %v", key, err)
		}
		if string(value) != want {
			t.Fatalf("get %q = %q, want %q", key, value, want)
		}
	}
}

func TestFlushAndIterate(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 128
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 100; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	it, err := d.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	cnt := 0
	for it.Next() {
		cnt++
	}
	if cnt != 100 {
		t.Fatalf("count=%d", cnt)
	}
}

func TestConcurrentOps(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 4096
	opt.SyncWrites = false
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := []byte(fmt.Sprintf("g%d:%d", g, i))
				if err := d.Put(k, []byte("x")); err != nil {
					t.Error(err)
					return
				}
				if _, err := d.Get(k); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestConcurrentSyncWritesRecoverAfterClose(t *testing.T) {
	const (
		workers   = 16
		perWorker = 100
	)

	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.MemTableBytes = 64 << 10
	opt.SyncWrites = true
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := []byte(fmt.Sprintf("worker-%02d-key-%03d", worker, i))
				value := []byte(fmt.Sprintf("value-%02d-%03d", worker, i))
				if err := d.Put(key, value); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for worker := 0; worker < workers; worker++ {
		for i := 0; i < perWorker; i++ {
			key := []byte(fmt.Sprintf("worker-%02d-key-%03d", worker, i))
			want := fmt.Sprintf("value-%02d-%03d", worker, i)
			value, err := d.Get(key)
			if err != nil {
				t.Fatalf("get %q: %v", key, err)
			}
			if string(value) != want {
				t.Fatalf("get %q = %q, want %q", key, value, want)
			}
		}
	}
}

func TestCloseCoordinatesWithConcurrentWriteSubmissions(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.SyncWrites = false
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 1_000; i++ {
				err := d.Put([]byte(fmt.Sprintf("worker-%d-%d", worker, i)), []byte("value"))
				if err == nil {
					continue
				}
				if err != ErrClosed {
					errCh <- err
				}
				return
			}
		}()
	}
	close(start)
	time.Sleep(time.Millisecond)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentFlushDoesNotCloseActiveWAL(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 32 << 10
	opt.SyncWrites = false
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 5_000; i++ {
			if err := d.Put([]byte(fmt.Sprintf("key-%05d", i)), []byte("value")); err != nil {
				errCh <- err
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := d.Flush(); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestManualCompactionPreservesNewestValues(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 128
	opt.BackgroundCompaction = false
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 25; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("new")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		v, err := d.Get([]byte(fmt.Sprintf("k%03d", i)))
		if err != nil || string(v) != "new" {
			t.Fatalf("key %d got value=%q err=%v", i, v, err)
		}
	}
}

func TestCompactCascadesFromL0IntoL2(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.L0CompactionTrigger = 1
	opt.L1MaxBytes = 1
	opt.MaxLevel = 3
	opt.MemTableBytes = 1 << 20
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	for i := 0; i < 200; i++ {
		key := []byte(fmt.Sprintf("key-%04d", i))
		if err := d.Put(key, []byte("abcdefghijklmnopqrstuvwxyz")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}

	compacted, err := d.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if !compacted {
		t.Fatal("expected L0 compaction")
	}
	if len(d.levels[0]) != 0 || len(d.levels[1]) == 0 {
		t.Fatalf("levels after L0 compaction: L0=%d L1=%d", len(d.levels[0]), len(d.levels[1]))
	}

	compacted, err = d.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if !compacted {
		t.Fatal("expected L1 compaction")
	}
	if len(d.levels[1]) != 0 || len(d.levels[2]) == 0 {
		t.Fatalf("levels after L1 compaction: L1=%d L2=%d", len(d.levels[1]), len(d.levels[2]))
	}
}

func TestCompactReturnsFalseBelowThresholds(t *testing.T) {
	d, err := Open(DefaultOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	compacted, err := d.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if compacted {
		t.Fatal("unexpected compaction")
	}
}

func TestSelectCompactionSourceMinimizesNextLevelOverlap(t *testing.T) {
	left := &sstable.Table{ID: 10, MinKey: "a", MaxKey: "m"}
	right := &sstable.Table{ID: 11, MinKey: "n", MaxKey: "z"}
	nextLevel := []*sstable.Table{
		{ID: 20, MinKey: "b", MaxKey: "l", Count: 100},
		{ID: 21, MinKey: "x", MaxKey: "z", Count: 10},
	}

	if got := selectCompactionSource([]*sstable.Table{left, right}, nextLevel, 1); got != right {
		t.Fatalf("selected table %d, want %d", got.ID, right.ID)
	}
}

func TestSnapshotPreservesOldMemtableVersion(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 1 << 20
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.Put([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	s := d.Snapshot()
	defer s.Close()
	if err := d.Put([]byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	v, err := s.Get([]byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("snapshot got %q err=%v", v, err)
	}
	v, err = d.Get([]byte("k"))
	if err != nil || string(v) != "v2" {
		t.Fatalf("db got %q err=%v", v, err)
	}
}

func TestIteratorSnapshotIsolation(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.MemTableBytes = 1 << 20
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	it, err := d.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	if err := d.Put([]byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal("expected first entry")
	}
	if string(it.Key()) != "a" || string(it.Value()) != "1" {
		t.Fatalf("iterator got %s=%s", it.Key(), it.Value())
	}
	if it.Next() {
		t.Fatal("unexpected second entry")
	}
}

func TestSnapshotDefersObsoleteSSTableDeletion(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.MemTableBytes = 1 << 20
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Put([]byte("a"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	oldPath := d.levels[0][0].Path
	snapshot := d.Snapshot()

	if err := d.Put([]byte("a"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(oldPath); err != nil {
		t.Fatalf("obsolete table removed while snapshot is active: %v", err)
	}
	value, err := snapshot.Get([]byte("a"))
	if err != nil || string(value) != "old" {
		t.Fatalf("snapshot value = %q, err = %v", value, err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("obsolete table still exists after snapshot release: %v", err)
	}
}

func TestWriteStallDurationGrowsExponentially(t *testing.T) {
	opt := DefaultOptions(t.TempDir())
	opt.L0SoftLimit = 8
	opt.L0HardLimit = 12
	opt.WriteStallBase = time.Millisecond
	opt.WriteStallMax = 20 * time.Millisecond
	if got := writeStallDuration(8, opt); got != 0 {
		t.Fatalf("below soft limit delay = %s", got)
	}
	if got := writeStallDuration(9, opt); got != time.Millisecond {
		t.Fatalf("first stall delay = %s", got)
	}
	if got := writeStallDuration(12, opt); got != 8*time.Millisecond {
		t.Fatalf("hard-limit delay = %s", got)
	}
	if got := writeStallDuration(100, opt); got != 16*time.Millisecond {
		t.Fatalf("capped pressure delay = %s", got)
	}
}

func TestCompactionUsesOnlyOverlappingNextLevelTables(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.MemTableBytes = 1 << 20
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	for _, key := range []string{"a", "b", "c"} {
		if err := d.Put([]byte(key), []byte("left")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"x", "y", "z"} {
		if err := d.Put([]byte(key), []byte("right")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	var untouchedID uint64
	for _, table := range d.levels[1] {
		if table.MinKey == "x" {
			untouchedID = table.ID
		}
	}
	if untouchedID == 0 {
		t.Fatal("missing non-overlapping L1 table")
	}

	if err := d.Put([]byte("b"), []byte("updated")); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	for _, table := range d.levels[1] {
		if table.ID == untouchedID {
			return
		}
	}
	t.Fatal("non-overlapping L1 table was unnecessarily compacted")
}

func TestCompactionOutputsRespectMaxFileSize(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	opt.MemTableBytes = 1 << 20
	opt.SSTableBlockBytes = 256
	opt.SSTableMaxBytes = 2048
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 80; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		if err := d.Put(key, []byte("abcdefghijklmnopqrstuvwxyz0123456789")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.compactLevel(0); err != nil {
		t.Fatal(err)
	}
	if len(d.levels[1]) < 2 {
		t.Fatalf("bounded compaction produced %d output table", len(d.levels[1]))
	}
	for _, table := range d.levels[1] {
		info, err := os.Stat(table.Path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > opt.SSTableMaxBytes {
			t.Fatalf("%s size %d exceeds limit %d", filepath.Base(table.Path), info.Size(), opt.SSTableMaxBytes)
		}
	}
}

func TestOpenRemovesManifestFlushedWALsBeforeReplay(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir)
	opt.BackgroundCompaction = false
	d, err := Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Put([]byte("durable"), []byte("sstable")); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	flushedID := d.mf.State.LastFlushedWALID
	lastSeq := d.seq.Load()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	stale, err := wal.Open(dir, flushedID)
	if err != nil {
		t.Fatal(err)
	}
	if err := stale.Append(codec.Record{Seq: lastSeq + 100, Type: codec.OpPut, Key: []byte("stale"), Value: []byte("bad")}, true); err != nil {
		t.Fatal(err)
	}
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	live, err := wal.Open(dir, flushedID+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := live.Append(codec.Record{Seq: lastSeq + 1, Type: codec.OpPut, Key: []byte("live"), Value: []byte("replayed")}, true); err != nil {
		t.Fatal(err)
	}
	if err := live.Close(); err != nil {
		t.Fatal(err)
	}

	d, err = Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Get([]byte("stale")); err != ErrNotFound {
		t.Fatalf("stale flushed WAL was replayed: %v", err)
	}
	if value, err := d.Get([]byte("live")); err != nil || string(value) != "replayed" {
		t.Fatalf("live WAL value = %q, err = %v", value, err)
	}
	if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%020d.wal", flushedID))); !os.IsNotExist(err) {
		t.Fatalf("flushed WAL still exists: %v", err)
	}
}
