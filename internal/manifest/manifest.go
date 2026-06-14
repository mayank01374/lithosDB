package manifest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	"github.com/mayank01374/lithosdb/internal/fsutil"
)

type TableMeta struct {
	ID     uint64 `json:"id"`
	Level  int    `json:"level"`
	File   string `json:"file"`
	MinKey string `json:"min_key"`
	MaxKey string `json:"max_key"`
	Count  uint64 `json:"count"`
}

type State struct {
	NextFileID       uint64      `json:"next_file_id"`
	LastSeq          uint64      `json:"last_seq"`
	LastFlushedWALID uint64      `json:"last_flushed_wal_id"`
	Tables           []TableMeta `json:"tables"`
}

type Manifest struct {
	mu    sync.Mutex
	path  string
	State State
}

func Open(dir string) (*Manifest, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	p := filepath.Join(dir, "MANIFEST.json")
	m := &Manifest{path: p, State: State{NextFileID: 1}}
	b, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return m, m.Save()
	}
	if err != nil {
		return nil, err
	}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &m.State); err != nil {
			return nil, err
		}
	}
	if m.State.NextFileID == 0 {
		m.State.NextFileID = 1
	}
	return m, nil
}

func (m *Manifest) AllocateID() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.State.NextFileID
	m.State.NextFileID++
	return id
}
func (m *Manifest) SetLastSeq(seq uint64) {
	m.mu.Lock()
	if seq > m.State.LastSeq {
		m.State.LastSeq = seq
	}
	m.mu.Unlock()
}

func (m *Manifest) Save() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saveLocked()
}

func (m *Manifest) saveLocked() error {
	tmp := m.path + ".tmp"
	b, err := json.MarshalIndent(m.State, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, m.path); err != nil {
		return err
	}
	return fsutil.SyncDir(filepath.Dir(m.path))
}

func (m *Manifest) ReplaceTables(add []TableMeta, remove map[uint64]bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.State.Tables[:0]
	for _, t := range m.State.Tables {
		if !remove[t.ID] {
			kept = append(kept, t)
		}
	}
	kept = append(kept, add...)
	m.State.Tables = kept
	return m.saveLocked()
}

func (m *Manifest) AddTable(t TableMeta) error { return m.ReplaceTables([]TableMeta{t}, nil) }

func (m *Manifest) AddTableSeqAndWAL(t TableMeta, seq, flushedWALID uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.State.Tables = append(m.State.Tables, t)
	if seq > m.State.LastSeq {
		m.State.LastSeq = seq
	}
	if flushedWALID > m.State.LastFlushedWALID {
		m.State.LastFlushedWALID = flushedWALID
	}
	return m.saveLocked()
}

func (m *Manifest) ReplaceTablesAndSeq(add []TableMeta, remove map[uint64]bool, seq uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.State.Tables[:0]
	for _, t := range m.State.Tables {
		if !remove[t.ID] {
			kept = append(kept, t)
		}
	}
	m.State.Tables = append(kept, add...)
	if seq > m.State.LastSeq {
		m.State.LastSeq = seq
	}
	return m.saveLocked()
}
