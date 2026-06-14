package sstable

import (
	"os"
	"strings"
	"testing"

	"github.com/mayank01374/lithosdb/internal/memtable"
)

func TestBlockChecksumDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	table, err := Build(dir, 0, 1, []memtable.Entry{
		{Key: "a", Value: []byte("value"), Seq: 1},
	}, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	path := table.Path
	offset := table.index[0].Offset
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], offset); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], offset); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	table, err = Open(path, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	_, err = table.Get([]byte("a"))
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("corrupt block error = %v", err)
	}
}

func TestBloomBitsRemainMapped(t *testing.T) {
	table, err := Build(t.TempDir(), 0, 1, []memtable.Entry{
		{Key: "mapped-key", Value: []byte("value"), Seq: 1},
	}, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	if table.filter == nil || len(table.filter.Bits) != 0 {
		t.Fatal("opened bloom filter copied its bitset onto the Go heap")
	}
	if !table.filter.MayContain([]byte("mapped-key")) {
		t.Fatal("mapped bloom filter rejected an inserted key")
	}
}
