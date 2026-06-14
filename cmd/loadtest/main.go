package main

import (
	"errors"
	"flag"
	"fmt"
	"math/bits"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	lsm "github.com/mayank01374/lithosdb"
)

type metrics struct {
	operations atomic.Uint64
	reads      atomic.Uint64
	writes     atomic.Uint64
	errors     atomic.Uint64
	zeroTime   atomic.Uint64
	totalNS    atomic.Uint64
	maxNS      atomic.Uint64
	buckets    [64]atomic.Uint64
	errorMu    sync.Mutex
	errorKinds map[string]uint64
}

func (m *metrics) record(read bool, elapsed time.Duration, err error) {
	ns := uint64(elapsed)
	if ns == 0 {
		m.zeroTime.Add(1)
	}
	m.operations.Add(1)
	m.totalNS.Add(ns)
	if read {
		m.reads.Add(1)
	} else {
		m.writes.Add(1)
	}
	if err != nil {
		m.errors.Add(1)
		m.errorMu.Lock()
		if m.errorKinds == nil {
			m.errorKinds = make(map[string]uint64)
		}
		m.errorKinds[err.Error()]++
		m.errorMu.Unlock()
	}
	for {
		old := m.maxNS.Load()
		if ns <= old || m.maxNS.CompareAndSwap(old, ns) {
			break
		}
	}
	us := (ns + uint64(time.Microsecond) - 1) / uint64(time.Microsecond)
	if us == 0 {
		us = 1
	}
	bucket := bits.Len64(us - 1)
	if bucket >= len(m.buckets) {
		bucket = len(m.buckets) - 1
	}
	m.buckets[bucket].Add(1)
}

func (m *metrics) percentile(p float64) time.Duration {
	total := m.operations.Load()
	if total == 0 {
		return 0
	}
	target := uint64(float64(total)*p + 0.999999)
	var seen uint64
	for i := range m.buckets {
		seen += m.buckets[i].Load()
		if seen >= target {
			return time.Duration(uint64(1)<<i) * time.Microsecond
		}
	}
	return time.Duration(m.maxNS.Load())
}

func (m *metrics) percentileText(p float64) string {
	total := m.operations.Load()
	if total == 0 {
		return "n/a"
	}
	target := uint64(float64(total)*p + 0.999999)
	if target <= m.zeroTime.Load() {
		return "n/a (timer resolution)"
	}
	return "<=" + m.percentile(p).String()
}

func main() {
	dir := flag.String("dir", "./load-data", "database directory")
	duration := flag.Duration("duration", 30*time.Second, "measured test duration")
	workers := flag.Int("workers", runtime.NumCPU(), "concurrent workers")
	readPercent := flag.Int("read-percent", 80, "percentage of operations that are reads")
	keyspace := flag.Int("keyspace", 10000, "number of keys")
	valueBytes := flag.Int("value-bytes", 256, "value size in bytes")
	syncWrites := flag.Bool("sync-writes", false, "fsync each WAL write")
	memtableMB := flag.Int("memtable-mb", 64, "memtable size in MiB")
	preload := flag.Bool("preload", true, "insert the full keyspace before measuring")
	clean := flag.Bool("clean", true, "destroy the database directory before starting")
	flag.Parse()

	if *duration <= 0 || *workers <= 0 || *keyspace <= 0 || *valueBytes < 0 ||
		*readPercent < 0 || *readPercent > 100 || *memtableMB <= 0 {
		flag.Usage()
		return
	}
	if *clean {
		must(lsm.Destroy(*dir))
	}

	opt := lsm.DefaultOptions(*dir)
	opt.SyncWrites = *syncWrites
	opt.MemTableBytes = *memtableMB << 20
	db, err := lsm.Open(opt)
	must(err)
	defer func() {
		must(db.Close())
	}()

	values := make([][]byte, *workers)
	for i := range values {
		values[i] = makeValue(*valueBytes, byte(i))
	}
	keys := make([][]byte, *keyspace)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%012d", i))
	}
	if *preload {
		fmt.Printf("preloading %d keys...\n", *keyspace)
		for i := range keys {
			must(db.Put(keys[i], values[0]))
		}
		must(db.Flush())
	}

	fmt.Printf(
		"running %s with %d workers, %d%% reads, sync-writes=%t...\n",
		duration.String(), *workers, *readPercent, *syncWrites,
	)
	var result metrics
	start := time.Now()
	stop := start.Add(*duration)
	var wg sync.WaitGroup
	for worker := 0; worker < *workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(worker + 1)))
			for time.Now().Before(stop) {
				k := keys[rng.Intn(len(keys))]
				read := rng.Intn(100) < *readPercent
				opStart := time.Now()
				var opErr error
				if read {
					_, opErr = db.Get(k)
					if errors.Is(opErr, lsm.ErrNotFound) {
						opErr = nil
					}
				} else {
					opErr = db.Put(k, values[worker])
				}
				result.record(read, time.Since(opStart), opErr)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	ops := result.operations.Load()
	avg := time.Duration(0)
	if ops > 0 {
		avg = time.Duration(result.totalNS.Load() / ops)
	}

	fmt.Printf("\noperations: %d (reads=%d writes=%d errors=%d)\n",
		ops, result.reads.Load(), result.writes.Load(), result.errors.Load())
	fmt.Printf("throughput: %.0f ops/sec\n", float64(ops)/elapsed.Seconds())
	fmt.Printf("latency: avg=%s p50=%s p75=%s p90=%s p95=%s p99=%s p99.9=%s max=%s\n",
		avg,
		result.percentileText(0.50),
		result.percentileText(0.75),
		result.percentileText(0.90),
		result.percentileText(0.95),
		result.percentileText(0.99),
		result.percentileText(0.999),
		time.Duration(result.maxNS.Load()),
	)
	if zero := result.zeroTime.Load(); zero > 0 {
		fmt.Printf("timer note: %d operations measured as 0s and were placed in the <=1us bucket\n", zero)
	}
	if result.errors.Load() > 0 {
		fmt.Println("error breakdown:")
		result.errorMu.Lock()
		for message, count := range result.errorKinds {
			fmt.Printf("  %d: %s\n", count, message)
		}
		result.errorMu.Unlock()
	}
	fmt.Printf("database stats: %+v\n", db.Stats())
}

func makeValue(size int, seed byte) []byte {
	value := make([]byte, size)
	for i := range value {
		value[i] = byte(int(seed) + i)
	}
	return value
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
