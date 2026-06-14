package memtable

import (
	"fmt"
	"sync"
	"testing"

	"github.com/mayank01374/lithosdb/internal/codec"
)

func TestTableMVCCOrdering(t *testing.T) {
	table := NewWithCapacity(1 << 20)
	table.Put(1, []byte("b"), []byte("old"))
	table.Put(3, []byte("a"), []byte("new"))
	table.Put(2, []byte("a"), []byte("old"))
	table.Delete(4, []byte("b"))

	entry, ok := table.GetAt([]byte("a"), 2)
	if !ok || string(entry.Value) != "old" {
		t.Fatalf("snapshot lookup = %#v, %v", entry, ok)
	}
	entry, ok = table.Get([]byte("b"))
	if !ok || entry.Type != codec.OpDelete {
		t.Fatalf("latest b = %#v, %v", entry, ok)
	}

	entries := table.EntriesSorted()
	got := make([]string, 0, len(entries))
	for _, entry := range entries {
		got = append(got, fmt.Sprintf("%s:%d", entry.Key, entry.Seq))
	}
	want := []string{"a:3", "a:2", "b:4", "b:1"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestTableConcurrentInsert(t *testing.T) {
	table := NewWithCapacity(4 << 20)
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				seq := uint64(worker*200 + i + 1)
				table.Put(seq, []byte(fmt.Sprintf("k-%d-%03d", worker, i)), []byte("v"))
			}
		}()
	}
	wg.Wait()
	if table.Len() != 1600 {
		t.Fatalf("len = %d, want 1600", table.Len())
	}
	if len(table.EntriesSorted()) != 1600 {
		t.Fatal("sorted traversal lost entries")
	}
}
