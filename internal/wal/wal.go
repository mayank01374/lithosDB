package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/mayank01374/lithosdb/internal/codec"
	"github.com/mayank01374/lithosdb/internal/fsutil"
)

type WAL struct {
	dir    string
	id     uint64
	path   string
	f      *os.File
	ioMu   sync.Mutex
	reqCh  chan appendReq
	close  chan struct{}
	closed bool
	mu     sync.Mutex
	wg     sync.WaitGroup
}

type appendReq struct {
	records []codec.Record
	sync    bool
	done    chan error
}

func walName(id uint64) string             { return fmt.Sprintf("%020d.wal", id) }
func walPath(dir string, id uint64) string { return filepath.Join(dir, walName(id)) }

func ExistingIDs(dir string) ([]uint64, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".wal") {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimSuffix(name, ".wal"), 10, 64)
		if err == nil {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func Open(dir string, id uint64) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	if id == 0 {
		id = 1
	}
	path := walPath(dir, id)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	w := &WAL{dir: dir, id: id, path: path, f: f, reqCh: make(chan appendReq, 4096), close: make(chan struct{})}
	w.wg.Add(1)
	go w.writer()
	return w, nil
}

func (w *WAL) ID() uint64 { return w.id }

func (w *WAL) Append(r codec.Record, syncWrite bool) error {
	return w.AppendBatch([]codec.Record{r}, syncWrite)
}

func (w *WAL) AppendBatch(records []codec.Record, syncWrite bool) error {
	if len(records) == 0 {
		return nil
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return errors.New("wal is closed")
	}
	req := appendReq{records: records, sync: syncWrite, done: make(chan error, 1)}
	select {
	case w.reqCh <- req:
		return <-req.done
	case <-w.close:
		return errors.New("wal is closed")
	}
}

func (w *WAL) writer() {
	defer w.wg.Done()
	for {
		select {
		case first := <-w.reqCh:
			w.writeBatch(first)
		case <-w.close:
			for {
				select {
				case r := <-w.reqCh:
					w.writeBatch(r)
				default:
					return
				}
			}
		}
	}
}

func (w *WAL) writeBatch(first appendReq) {
	batch := []appendReq{first}
	needSync := first.sync
	for len(batch) < 1024 {
		select {
		case r := <-w.reqCh:
			batch = append(batch, r)
			needSync = needSync || r.sync
		default:
			goto WRITE
		}
	}
WRITE:
	var buf bytes.Buffer
	var err error
	for _, r := range batch {
		for _, record := range r.records {
			if _, e := codec.EncodeRecord(&buf, record); e != nil && err == nil {
				err = e
			}
		}
	}
	if err == nil {
		w.ioMu.Lock()
		if _, err = w.f.Write(buf.Bytes()); err == nil && needSync {
			err = w.f.Sync()
		}
		w.ioMu.Unlock()
	}
	for _, r := range batch {
		r.done <- err
	}
}

func (w *WAL) Sync() error { w.ioMu.Lock(); defer w.ioMu.Unlock(); return w.f.Sync() }
func (w *WAL) Close() error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.close)
	}
	w.mu.Unlock()
	w.wg.Wait()
	w.ioMu.Lock()
	defer w.ioMu.Unlock()
	return w.f.Close()
}
func (w *WAL) Path() string { return w.path }

func Remove(dir string, id uint64) error {
	err := os.Remove(walPath(dir, id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		_ = fsutil.SyncDir(dir)
	}
	return err
}

func RemoveThrough(dir string, maxID uint64) error {
	if maxID == 0 {
		return nil
	}
	ids, err := ExistingIDs(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, id := range ids {
		if id > maxID {
			break
		}
		err := os.Remove(walPath(dir, id))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		removed = removed || err == nil
	}
	if removed {
		return fsutil.SyncDir(dir)
	}
	return nil
}

func Replay(dir string, fn func(codec.Record) error) (uint64, error) {
	ids, err := ExistingIDs(dir)
	if err != nil {
		return 0, err
	}
	var maxSeq uint64
	for _, id := range ids {
		f, err := os.Open(walPath(dir, id))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return maxSeq, err
		}
		for {
			rec, _, err := codec.DecodeRecord(f)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = f.Close()
				return maxSeq, fmt.Errorf("wal replay %s failed: %w", walName(id), err)
			}
			if rec.Seq > maxSeq {
				maxSeq = rec.Seq
			}
			if err := fn(rec); err != nil {
				_ = f.Close()
				return maxSeq, err
			}
		}
		if err := f.Close(); err != nil {
			return maxSeq, err
		}
	}
	return maxSeq, nil
}
