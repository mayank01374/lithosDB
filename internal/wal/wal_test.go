package wal

import (
	"fmt"
	"testing"

	"github.com/mayank01374/lithosdb/internal/codec"
)

func TestAppendBatchReplaysEveryRecord(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 1)
	if err != nil {
		t.Fatal(err)
	}

	records := make([]codec.Record, 256)
	for i := range records {
		records[i] = codec.Record{
			Seq:   uint64(i + 1),
			Type:  codec.OpPut,
			Key:   []byte(fmt.Sprintf("key-%03d", i)),
			Value: []byte(fmt.Sprintf("value-%03d", i)),
		}
	}
	if err := w.AppendBatch(records, true); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var replayed []codec.Record
	maxSeq, err := Replay(dir, func(record codec.Record) error {
		replayed = append(replayed, record)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if maxSeq != uint64(len(records)) {
		t.Fatalf("max sequence = %d, want %d", maxSeq, len(records))
	}
	if len(replayed) != len(records) {
		t.Fatalf("replayed %d records, want %d", len(replayed), len(records))
	}
	for i, record := range replayed {
		if string(record.Key) != string(records[i].Key) || string(record.Value) != string(records[i].Value) {
			t.Fatalf("record %d = %q:%q, want %q:%q", i, record.Key, record.Value, records[i].Key, records[i].Value)
		}
	}
}
