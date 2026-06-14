# LithosDB

LithosDB is an embedded LSM-tree key-value database written in Go. I built it to
learn the parts that sit below a normal database API: WAL recovery, memtables,
SSTables, compaction, snapshots, caching, and concurrent writes.

It is usable, but it is still a systems project, not a RocksDB replacement.

## Current numbers

Both runs used 16 workers, 10,000 preloaded keys, 80% reads, 20% writes, 256-byte
values, and a clean database. Tests ran for 60 seconds on Windows through
MINGW64.

| Mode | Operations | Reads | Writes | Errors | Throughput | Avg latency | p95 | p99 | p99.9 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `sync-writes=false` | 9,774,247 | 7,819,775 | 1,954,472 | 0 | 162,517 ops/sec | 98.267 us | <=1.024 ms | <=2.048 ms | <=2.048 ms | 439.912 ms |
| `sync-writes=true` | 1,837,777 | 1,469,299 | 368,478 | 0 | 30,628 ops/sec | 522.145 us | <=4.096 ms | <=8.192 ms | <=16.384 ms | 182.375 ms |

The Windows timer returned zero elapsed time for many fast operations, so p50,
p75, and some p90 values were not reliable and are intentionally omitted.
Throughput, average latency, higher percentiles, error counts, and max latency
are still reported by the load tool. These are local results, not universal
claims.

## What is in it

- Rotating CRC32-protected write-ahead logs with recovery and WAL cleanup
- DB-level write batching and WAL group commit, including durable batched fsync
- Arena-backed concurrent skiplist memtable with MVCC versions and tombstones
- Mutable and immutable memtables with asynchronous flushing
- Block-based SSTables with sparse indexes and block checksums
- Memory-mapped SSTable reads and memory-mapped Bloom filters
- Sharded bounded LRU block cache
- Snapshot reads and snapshot-isolated ordered iterators
- Streaming k-way merge iteration and compaction
- Size-based leveled compaction from L0 through later levels
- Bounded compaction output files and overlap-aware source selection
- Reference-counted table versions so snapshots can retain obsolete files safely
- Write backpressure when immutable memtables or L0 files pile up
- Manifest persistence with file and parent-directory sync
- CLI, Go API, recovery tests, concurrency tests, and a load generator

## Run it

Requires Go 1.23.2 or newer.

```bash
go test ./...
go vet ./...
go run ./cmd/lithosDB -dir ./data
```

Race test:

```bash
go test -race ./...
```

On Windows this needs a working 64-bit C compiler because the Go race detector
uses CGO.

## CLI

```text
put name mayank
get name
del name
scan
stats
compact
exit
```

## Go API

```go
package main

import (
	"fmt"
	"log"

	lithosdb "github.com/mayank01374/lithosdb"
)

func main() {
	db, err := lithosdb.Open(lithosdb.DefaultOptions("./data"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Put([]byte("name"), []byte("mayank")); err != nil {
		log.Fatal(err)
	}

	value, err := db.Get([]byte("name"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(value))
}
```

Snapshots and iterators hold table references. Close them when finished.

## Load test

Fast run where WAL writes are not fsynced before acknowledgement:

```bash
go run ./cmd/loadtest \
  -duration 60s \
  -workers 16 \
  -read-percent 80 \
  -value-bytes 256 \
  -sync-writes=false \
  -clean=true
```

Durable run using batched WAL fsync:

```bash
go run ./cmd/loadtest \
  -duration 60s \
  -workers 16 \
  -read-percent 80 \
  -value-bytes 256 \
  -sync-writes=true \
  -clean=true
```

The load tool reports operation counts, throughput, latency buckets, timer
resolution issues, error breakdowns, memtable state, and SSTables per level.

## Main defaults

- Memtable: 64 MiB
- SSTable block target: 4 KiB
- SSTable file limit: 64 MiB
- L0 compaction trigger: 4 files
- L1 target: 64 MiB, with a 10x size increase per later level
- Block cache: 64 MiB across 16 shards
- Synchronous WAL writes: enabled
- Background flush and compaction: enabled

## Still missing

- Crash and power-loss fault injection around every fsync and rename boundary
- Fuzzing for WAL, manifest, and SSTable decoding
- Proper metrics and tracing
- Long soak tests and disk-full testing
- Benchmarks against Pebble, Badger, RocksDB, and different storage devices
