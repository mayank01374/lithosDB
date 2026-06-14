package db

import (
	"container/list"
	"encoding/binary"
	"hash/fnv"
	"sync"
)

type CacheKey struct {
	FileID uint64
	Offset int64
}

type CacheEntry struct {
	Key  CacheKey
	Data []byte
}

type BlockCache struct {
	maxBytes int
	curBytes int
	mu       sync.Mutex
	ll       *list.List
	cache    map[CacheKey]*list.Element
}

func NewBlockCache(maxBytes int) *BlockCache {
	return &BlockCache{
		maxBytes: maxBytes,
		ll:       list.New(),
		cache:    make(map[CacheKey]*list.Element),
	}
}

func (c *BlockCache) Get(k CacheKey) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ele, ok := c.cache[k]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(ele)
	return ele.Value.(*CacheEntry).Data, true
}

func (c *BlockCache) Put(k CacheKey, data []byte) {
	if c.maxBytes <= 0 || len(data) > c.maxBytes {
		return
	}
	stored := append([]byte(nil), data...)
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele, ok := c.cache[k]; ok {
		entry := ele.Value.(*CacheEntry)
		c.curBytes += len(stored) - len(entry.Data)
		entry.Data = stored
		c.ll.MoveToFront(ele)
	} else {
		ele := c.ll.PushFront(&CacheEntry{Key: k, Data: stored})
		c.cache[k] = ele
		c.curBytes += len(stored)
	}
	for c.curBytes > c.maxBytes {
		ele := c.ll.Back()
		if ele == nil {
			break
		}
		c.ll.Remove(ele)
		entry := ele.Value.(*CacheEntry)
		delete(c.cache, entry.Key)
		c.curBytes -= len(entry.Data)
	}
}

func (c *BlockCache) GetBlock(fileID uint64, offset int64) ([]byte, bool) {
	return c.Get(CacheKey{FileID: fileID, Offset: offset})
}

func (c *BlockCache) PutBlock(fileID uint64, offset int64, data []byte) {
	c.Put(CacheKey{FileID: fileID, Offset: offset}, data)
}

func (c *BlockCache) RemoveFile(fileID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, ele := range c.cache {
		if key.FileID != fileID {
			continue
		}
		entry := ele.Value.(*CacheEntry)
		c.ll.Remove(ele)
		delete(c.cache, key)
		c.curBytes -= len(entry.Data)
	}
}

type ShardedCache struct {
	shards []*BlockCache
	count  uint64
}

func NewShardedCache(maxBytes, numShards int) *ShardedCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	if numShards <= 0 {
		numShards = 16
	}
	sc := &ShardedCache{
		shards: make([]*BlockCache, numShards),
		count:  uint64(numShards),
	}
	base := maxBytes / numShards
	remainder := maxBytes % numShards
	for i := range sc.shards {
		shardBytes := base
		if i < remainder {
			shardBytes++
		}
		sc.shards[i] = NewBlockCache(shardBytes)
	}
	return sc
}

func (sc *ShardedCache) getShard(k CacheKey) *BlockCache {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[0:8], k.FileID)
	binary.LittleEndian.PutUint64(b[8:16], uint64(k.Offset))
	h := fnv.New64a()
	_, _ = h.Write(b[:])
	return sc.shards[h.Sum64()%sc.count]
}

func (sc *ShardedCache) GetBlock(fileID uint64, offset int64) ([]byte, bool) {
	key := CacheKey{FileID: fileID, Offset: offset}
	return sc.getShard(key).Get(key)
}

func (sc *ShardedCache) PutBlock(fileID uint64, offset int64, data []byte) {
	key := CacheKey{FileID: fileID, Offset: offset}
	sc.getShard(key).Put(key, data)
}

func (sc *ShardedCache) RemoveFile(fileID uint64) {
	for _, shard := range sc.shards {
		shard.RemoveFile(fileID)
	}
}
