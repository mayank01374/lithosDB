package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/mayank01374/lithosdb/internal/bloom"
	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/fsutil"
	"github.com/mayank01374/lithosdb/internal/memtable"
)

var ErrNotFound = errors.New("not found")

const magic uint32 = 0x474f4c53
const (
	legacyVersion uint32 = 3
	version       uint32 = 4
)
const defaultBlockSize = 4 << 10

type Entry struct {
	Key   []byte
	Value []byte
	Type  codec.OpType
	Seq   uint64
}

type Table struct {
	ID        uint64
	Level     int
	Path      string
	MinKey    string
	MaxKey    string
	Count     uint64
	index     []blockIndexEntry
	filter    *bloom.Filter
	dataEnd   int64
	f         *os.File
	mapped    *mappedFile
	cache     BlockCache
	mu        sync.RWMutex
	refs      atomic.Int64
	stale     atomic.Bool
	checksums bool
}

type BlockCache interface {
	GetBlock(fileID uint64, offset int64) ([]byte, bool)
	PutBlock(fileID uint64, offset int64, data []byte)
	RemoveFile(fileID uint64)
}

type blockIndexEntry struct {
	FirstKey string
	LastKey  string
	Offset   int64
	Size     uint32
}

type meta struct {
	Magic        uint32
	Version      uint32
	Count        uint64
	IndexOffset  uint64
	FilterOffset uint64
	MinKey       string
	MaxKey       string
}

type EntryIterator interface {
	Next() bool
	Entry() Entry
	Err() error
	Close() error
}

func FileName(level int, id uint64) string { return fmt.Sprintf("L%d_%020d.sst", level, id) }

func Build(dir string, level int, id uint64, entries []memtable.Entry, fpRate float64) (*Table, error) {
	if len(entries) == 0 {
		return nil, errors.New("cannot build empty sstable")
	}
	it := &sliceBuildIterator{entries: entries, idx: -1}
	return BuildFromIterator(dir, level, id, it, len(entries), fpRate, defaultBlockSize)
}

func BuildFromIterator(dir string, level int, id uint64, it EntryIterator, estimatedCount int, fpRate float64, blockSize int) (*Table, error) {
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	if estimatedCount <= 0 {
		estimatedCount = 1024
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, FileName(level, id))
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	filter := bloom.New(estimatedCount, fpRate)
	idx := make([]blockIndexEntry, 0, estimatedCount/128+1)
	var off int64
	var block bytes.Buffer
	var firstKey string
	var minKey, maxKey string
	var count uint64
	var lastKey string

	flushBlock := func() error {
		if block.Len() == 0 {
			return nil
		}
		storedSize := block.Len() + 4
		idx = append(idx, blockIndexEntry{FirstKey: firstKey, LastKey: lastKey, Offset: off, Size: uint32(storedSize)})
		n, err := bw.Write(block.Bytes())
		if err != nil {
			return err
		}
		var checksum [4]byte
		binary.LittleEndian.PutUint32(checksum[:], crc32.ChecksumIEEE(block.Bytes()))
		m, err := bw.Write(checksum[:])
		if err != nil {
			return err
		}
		off += int64(n + m)
		block.Reset()
		firstKey = ""
		return nil
	}

	for it.Next() {
		e := it.Entry()
		if len(e.Key) == 0 {
			continue
		}
		if count == 0 {
			minKey = string(e.Key)
		}
		maxKey = string(e.Key)
		filter.Add(e.Key)
		if block.Len() == 0 {
			firstKey = string(e.Key)
		}
		if _, err := writeEntry(&block, e); err != nil {
			f.Close()
			os.Remove(tmp)
			return nil, err
		}
		count++
		lastKey = string(e.Key)
		if block.Len() >= blockSize {
			if err := flushBlock(); err != nil {
				f.Close()
				os.Remove(tmp)
				return nil, err
			}
		}
	}
	if err := it.Err(); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if count == 0 {
		f.Close()
		os.Remove(tmp)
		return nil, errors.New("cannot build empty sstable")
	}
	if err := flushBlock(); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}

	indexOffset := uint64(off)
	if err := writeIndex(f, idx); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	cur, _ := f.Seek(0, io.SeekCurrent)
	filterOffset := uint64(cur)
	if err := writeFilter(f, filter); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	m := meta{Magic: magic, Version: version, Count: count, IndexOffset: indexOffset, FilterOffset: filterOffset, MinKey: minKey, MaxKey: maxKey}
	if err := writeMeta(f, m); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	if err := fsutil.SyncDir(dir); err != nil {
		return nil, err
	}
	return Open(path, id, level)
}

func BuildBoundedFromIterator(
	dir string,
	level int,
	allocateID func() uint64,
	it EntryIterator,
	fpRate float64,
	blockSize int,
	maxFileBytes int64,
) ([]*Table, error) {
	if maxFileBytes <= 0 {
		return nil, errors.New("max sstable size must be positive")
	}
	target := maxFileBytes * 3 / 4
	if target < 1 {
		target = 1
	}
	var (
		out       []*Table
		chunk     []Entry
		chunkSize int64
		lastKey   []byte
	)
	cleanup := func() {
		for _, table := range out {
			_ = table.Close()
			_ = os.Remove(table.Path)
		}
	}
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		tables, err := buildBoundedChunk(dir, level, allocateID, chunk, fpRate, blockSize, maxFileBytes)
		if err != nil {
			return err
		}
		out = append(out, tables...)
		chunk = nil
		chunkSize = 0
		lastKey = nil
		return nil
	}

	for it.Next() {
		entry := cloneEntry(it.Entry())
		size := int64(17 + len(entry.Key) + len(entry.Value))
		if len(chunk) > 0 && chunkSize+size > target && !bytes.Equal(lastKey, entry.Key) {
			if err := flush(); err != nil {
				cleanup()
				return nil, err
			}
		}
		chunk = append(chunk, entry)
		chunkSize += size
		lastKey = entry.Key
	}
	if err := it.Err(); err != nil {
		cleanup()
		return nil, err
	}
	if err := flush(); err != nil {
		cleanup()
		return nil, err
	}
	if len(out) == 0 {
		return nil, errors.New("cannot build empty sstable")
	}
	return out, nil
}

func buildBoundedChunk(
	dir string,
	level int,
	allocateID func() uint64,
	entries []Entry,
	fpRate float64,
	blockSize int,
	maxFileBytes int64,
) ([]*Table, error) {
	id := allocateID()
	it := &entrySliceIterator{entries: entries, idx: -1}
	table, err := BuildFromIterator(dir, level, id, it, len(entries), fpRate, blockSize)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(table.Path)
	if err != nil {
		_ = table.Close()
		_ = os.Remove(table.Path)
		return nil, err
	}
	if info.Size() <= maxFileBytes {
		return []*Table{table}, nil
	}
	_ = table.Close()
	_ = os.Remove(table.Path)

	split := splitAtKeyBoundary(entries)
	if split == 0 {
		return nil, fmt.Errorf("single-key sstable requires %d bytes, exceeds limit %d", info.Size(), maxFileBytes)
	}
	left, err := buildBoundedChunk(dir, level, allocateID, entries[:split], fpRate, blockSize, maxFileBytes)
	if err != nil {
		return nil, err
	}
	right, err := buildBoundedChunk(dir, level, allocateID, entries[split:], fpRate, blockSize, maxFileBytes)
	if err != nil {
		for _, built := range left {
			_ = built.Close()
			_ = os.Remove(built.Path)
		}
		return nil, err
	}
	return append(left, right...), nil
}

func splitAtKeyBoundary(entries []Entry) int {
	if len(entries) < 2 {
		return 0
	}
	mid := len(entries) / 2
	for split := mid; split < len(entries); split++ {
		if !bytes.Equal(entries[split-1].Key, entries[split].Key) {
			return split
		}
	}
	for split := mid; split > 0; split-- {
		if !bytes.Equal(entries[split-1].Key, entries[split].Key) {
			return split
		}
	}
	return 0
}

func cloneEntry(entry Entry) Entry {
	return Entry{
		Key:   append([]byte(nil), entry.Key...),
		Value: append([]byte(nil), entry.Value...),
		Type:  entry.Type,
		Seq:   entry.Seq,
	}
}

func Open(path string, id uint64, level int) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() < 8 {
		f.Close()
		return nil, errors.New("sstable too small")
	}
	if _, err := f.Seek(-8, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	var metaLen uint64
	if err := binary.Read(f, binary.LittleEndian, &metaLen); err != nil {
		f.Close()
		return nil, err
	}
	if int64(metaLen)+8 > st.Size() {
		f.Close()
		return nil, errors.New("invalid metadata")
	}
	if _, err := f.Seek(-(int64(metaLen) + 8), io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	mb := make([]byte, metaLen)
	if _, err := io.ReadFull(f, mb); err != nil {
		f.Close()
		return nil, err
	}
	m, err := readMeta(bytes.NewReader(mb))
	if err != nil {
		f.Close()
		return nil, err
	}
	if m.Magic != magic || (m.Version != legacyVersion && m.Version != version) {
		f.Close()
		return nil, errors.New("bad sstable magic/version")
	}
	if _, err := f.Seek(int64(m.IndexOffset), io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	idx, err := readIndex(io.LimitReader(f, int64(m.FilterOffset-m.IndexOffset)))
	if err != nil {
		f.Close()
		return nil, err
	}
	mapped, err := mapFile(f, st.Size())
	if err != nil {
		f.Close()
		return nil, err
	}
	filterEnd := st.Size() - int64(metaLen) - 8
	flt, err := readMappedFilter(mapped, int64(m.FilterOffset), filterEnd)
	if err != nil {
		_ = mapped.close()
		f.Close()
		return nil, err
	}
	return &Table{ID: id, Level: level, Path: path, MinKey: m.MinKey, MaxKey: m.MaxKey, Count: m.Count, index: idx, filter: flt, dataEnd: int64(m.IndexOffset), f: f, mapped: mapped, checksums: m.Version >= version}, nil
}

func (t *Table) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var first error
	if t.cache != nil {
		t.cache.RemoveFile(t.ID)
		t.cache = nil
	}
	if t.mapped != nil {
		if err := t.mapped.close(); err != nil {
			first = err
		}
		t.mapped = nil
	}
	if t.f != nil {
		if err := t.f.Close(); err != nil && first == nil {
			first = err
		}
		t.f = nil
	}
	return first
}

func (t *Table) SetBlockCache(cache BlockCache) {
	t.mu.Lock()
	t.cache = cache
	t.mu.Unlock()
}

func (t *Table) Ref() {
	t.refs.Add(1)
}

func (t *Table) Unref() {
	if t.refs.Add(-1) != 0 || !t.stale.Load() {
		return
	}
	_ = t.Close()
	_ = os.Remove(t.Path)
}

func (t *Table) MarkObsolete() {
	t.stale.Store(true)
	if t.refs.Load() == 0 {
		_ = t.Close()
		_ = os.Remove(t.Path)
	}
}

func (t *Table) Get(key []byte) (Entry, error) { return t.GetAt(key, ^uint64(0)) }

func (t *Table) GetAt(key []byte, snapshotSeq uint64) (Entry, error) {
	ks := string(key)
	if ks < t.MinKey || ks > t.MaxKey {
		return Entry{}, ErrNotFound
	}
	if t.filter != nil && !t.filter.MayContain(key) {
		return Entry{}, ErrNotFound
	}
	bi := sort.Search(len(t.index), func(i int) bool { return t.index[i].LastKey >= ks })
	if bi >= len(t.index) {
		return Entry{}, ErrNotFound
	}
	for ; bi < len(t.index) && t.index[bi].FirstKey <= ks; bi++ {
		block, err := t.readBlock(bi)
		if err != nil {
			return Entry{}, err
		}
		r := bytes.NewReader(block)
		for r.Len() > 0 {
			e, err := readEntry(r)
			if err != nil {
				return Entry{}, err
			}
			cmp := bytes.Compare(e.Key, key)
			if cmp == 0 && e.Seq <= snapshotSeq {
				return e, nil
			}
			if cmp > 0 {
				break
			}
		}
	}
	return Entry{}, ErrNotFound
}

func (t *Table) readBlock(i int) ([]byte, error) {
	if i < 0 || i >= len(t.index) {
		return nil, io.EOF
	}
	ie := t.index[i]
	t.mu.RLock()
	mapped := t.mapped
	cache := t.cache
	if mapped == nil {
		t.mu.RUnlock()
		return nil, errors.New("sstable is closed")
	}
	if cache != nil {
		if data, ok := cache.GetBlock(t.ID, ie.Offset); ok {
			t.mu.RUnlock()
			return data, nil
		}
	}
	buf, err := mapped.read(ie.Offset, ie.Size)
	if err != nil {
		t.mu.RUnlock()
		return nil, fmt.Errorf("read mapped block: %w", err)
	}
	if t.checksums {
		if len(buf) < 4 {
			t.mu.RUnlock()
			return nil, errors.New("sstable block checksum missing")
		}
		payload := buf[:len(buf)-4]
		expected := binary.LittleEndian.Uint32(buf[len(buf)-4:])
		if crc32.ChecksumIEEE(payload) != expected {
			t.mu.RUnlock()
			return nil, errors.New("sstable block checksum mismatch")
		}
		buf = payload
	}
	if cache != nil {
		cache.PutBlock(t.ID, ie.Offset, buf)
	}
	t.mu.RUnlock()
	return buf, nil
}

func (t *Table) NewIterator() *Iterator { return &Iterator{table: t, blockIdx: -1} }

type Iterator struct {
	table    *Table
	blockIdx int
	r        *bytes.Reader
	cur      Entry
	err      error
}

func (it *Iterator) Next() bool {
	if it.err != nil {
		return false
	}
	for {
		if it.r != nil && it.r.Len() > 0 {
			it.cur, it.err = readEntry(it.r)
			return it.err == nil
		}
		it.blockIdx++
		if it.blockIdx >= len(it.table.index) {
			return false
		}
		b, err := it.table.readBlock(it.blockIdx)
		if err != nil {
			it.err = err
			return false
		}
		it.r = bytes.NewReader(b)
	}
}
func (it *Iterator) Entry() Entry { return it.cur }
func (it *Iterator) Err() error   { return it.err }
func (it *Iterator) Close() error { it.r = nil; return nil }

func (t *Table) ScanAll() ([]Entry, error) {
	it := t.NewIterator()
	defer it.Close()
	out := make([]Entry, 0)
	for it.Next() {
		out = append(out, it.Entry())
	}
	return out, it.Err()
}

func writeEntry(w io.Writer, e Entry) (int, error) {
	hdr := make([]byte, 8+1+4+4)
	binary.LittleEndian.PutUint64(hdr[0:8], e.Seq)
	hdr[8] = byte(e.Type)
	binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(e.Key)))
	binary.LittleEndian.PutUint32(hdr[13:17], uint32(len(e.Value)))
	n, err := w.Write(hdr)
	if err != nil {
		return n, err
	}
	m, err := w.Write(e.Key)
	n += m
	if err != nil {
		return n, err
	}
	m, err = w.Write(e.Value)
	n += m
	return n, err
}
func readEntry(r io.Reader) (Entry, error) { e, _, err := readEntryN(r); return e, err }
func readEntryN(r io.Reader) (Entry, int, error) {
	hdr := make([]byte, 17)
	n, err := io.ReadFull(r, hdr)
	if err != nil {
		return Entry{}, n, err
	}
	kl := binary.LittleEndian.Uint32(hdr[9:13])
	vl := binary.LittleEndian.Uint32(hdr[13:17])
	body := make([]byte, int(kl)+int(vl))
	m, err := io.ReadFull(r, body)
	n += m
	if err != nil {
		return Entry{}, n, err
	}
	return Entry{Seq: binary.LittleEndian.Uint64(hdr[0:8]), Type: codec.OpType(hdr[8]), Key: append([]byte(nil), body[:kl]...), Value: append([]byte(nil), body[kl:]...)}, n, nil
}

func writeIndex(w io.Writer, idx []blockIndexEntry) error {
	if err := binary.Write(w, binary.LittleEndian, uint64(len(idx))); err != nil {
		return err
	}
	for _, it := range idx {
		if err := writeBytes(w, []byte(it.FirstKey)); err != nil {
			return err
		}
		if err := writeBytes(w, []byte(it.LastKey)); err != nil {
			return err
		}
		if err := binary.Write(w, binary.LittleEndian, it.Offset); err != nil {
			return err
		}
		if err := binary.Write(w, binary.LittleEndian, it.Size); err != nil {
			return err
		}
	}
	return nil
}
func readIndex(r io.Reader) ([]blockIndexEntry, error) {
	var n uint64
	if err := binary.Read(r, binary.LittleEndian, &n); err != nil {
		return nil, err
	}
	out := make([]blockIndexEntry, 0, n)
	for i := uint64(0); i < n; i++ {
		k, err := readBytes(r)
		if err != nil {
			return nil, err
		}
		lk, err := readBytes(r)
		if err != nil {
			return nil, err
		}
		var off int64
		if err := binary.Read(r, binary.LittleEndian, &off); err != nil {
			return nil, err
		}
		var sz uint32
		if err := binary.Read(r, binary.LittleEndian, &sz); err != nil {
			return nil, err
		}
		out = append(out, blockIndexEntry{FirstKey: string(k), LastKey: string(lk), Offset: off, Size: sz})
	}
	return out, nil
}
func writeFilter(w io.Writer, f *bloom.Filter) error {
	if err := binary.Write(w, binary.LittleEndian, f.M); err != nil {
		return err
	}
	if _, err := w.Write([]byte{f.K}); err != nil {
		return err
	}
	return writeBytes(w, f.Bits)
}
func readMappedFilter(mapped *mappedFile, offset, end int64) (*bloom.Filter, error) {
	const headerSize = 8 + 1 + 4
	if offset < 0 || end < offset || end-offset < headerSize {
		return nil, errors.New("invalid bloom filter bounds")
	}
	header, err := mapped.read(offset, headerSize)
	if err != nil {
		return nil, err
	}
	m := binary.LittleEndian.Uint64(header[0:8])
	k := header[8]
	length := binary.LittleEndian.Uint32(header[9:13])
	bitsOffset := offset + headerSize
	if bitsOffset+int64(length) < bitsOffset || bitsOffset+int64(length) > end {
		return nil, errors.New("invalid bloom filter length")
	}
	return bloom.NewMapped(m, k, uint64(bitsOffset), length, mapped), nil
}
func writeMeta(w io.Writer, m meta) error {
	var b bytes.Buffer
	binary.Write(&b, binary.LittleEndian, m.Magic)
	binary.Write(&b, binary.LittleEndian, m.Version)
	binary.Write(&b, binary.LittleEndian, m.Count)
	binary.Write(&b, binary.LittleEndian, m.IndexOffset)
	binary.Write(&b, binary.LittleEndian, m.FilterOffset)
	writeBytes(&b, []byte(m.MinKey))
	writeBytes(&b, []byte(m.MaxKey))
	if _, err := w.Write(b.Bytes()); err != nil {
		return err
	}
	return binary.Write(w, binary.LittleEndian, uint64(b.Len()))
}
func readMeta(r io.Reader) (meta, error) {
	var m meta
	binary.Read(r, binary.LittleEndian, &m.Magic)
	binary.Read(r, binary.LittleEndian, &m.Version)
	binary.Read(r, binary.LittleEndian, &m.Count)
	binary.Read(r, binary.LittleEndian, &m.IndexOffset)
	binary.Read(r, binary.LittleEndian, &m.FilterOffset)
	mn, err := readBytes(r)
	if err != nil {
		return m, err
	}
	mx, err := readBytes(r)
	if err != nil {
		return m, err
	}
	m.MinKey = string(mn)
	m.MaxKey = string(mx)
	return m, nil
}
func writeBytes(w io.Writer, b []byte) error {
	if err := binary.Write(w, binary.LittleEndian, uint32(len(b))); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}
func readBytes(r io.Reader) ([]byte, error) {
	var n uint32
	if err := binary.Read(r, binary.LittleEndian, &n); err != nil {
		return nil, err
	}
	b := make([]byte, n)
	_, err := io.ReadFull(r, b)
	return b, err
}

type sliceBuildIterator struct {
	entries []memtable.Entry
	idx     int
}

func (it *sliceBuildIterator) Next() bool { it.idx++; return it.idx < len(it.entries) }
func (it *sliceBuildIterator) Entry() Entry {
	e := it.entries[it.idx]
	return Entry{Key: []byte(e.Key), Value: e.Value, Type: e.Type, Seq: e.Seq}
}
func (it *sliceBuildIterator) Err() error   { return nil }
func (it *sliceBuildIterator) Close() error { return nil }

type entrySliceIterator struct {
	entries []Entry
	idx     int
}

func (it *entrySliceIterator) Next() bool {
	it.idx++
	return it.idx < len(it.entries)
}
func (it *entrySliceIterator) Entry() Entry { return it.entries[it.idx] }
func (it *entrySliceIterator) Err() error   { return nil }
func (it *entrySliceIterator) Close() error { return nil }
