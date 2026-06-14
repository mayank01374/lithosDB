package db

import "time"

type Options struct {
	Dir                  string
	MemTableBytes        int
	SyncWrites           bool
	BloomFalsePositive   float64
	L0CompactionTrigger  int
	L1MaxBytes           int64
	MaxLevel             int
	BackgroundCompaction bool
	FlushInterval        time.Duration
	SSTableBlockBytes    int
	SSTableMaxBytes      int64
	BlockCacheBytes      int
	BlockCacheShards     int
	L0SoftLimit          int
	L0HardLimit          int
	WriteStallBase       time.Duration
	WriteStallMax        time.Duration
}

func DefaultOptions(dir string) Options {
	return Options{
		Dir:                  dir,
		MemTableBytes:        64 << 20,
		SyncWrites:           true,
		BloomFalsePositive:   0.01,
		L0CompactionTrigger:  4,
		L1MaxBytes:           64 << 20,
		MaxLevel:             4,
		BackgroundCompaction: true,
		FlushInterval:        2 * time.Second,
		SSTableBlockBytes:    4 << 10,
		SSTableMaxBytes:      64 << 20,
		BlockCacheBytes:      64 << 20,
		BlockCacheShards:     16,
		L0SoftLimit:          8,
		L0HardLimit:          12,
		WriteStallBase:       time.Millisecond,
		WriteStallMax:        250 * time.Millisecond,
	}
}
