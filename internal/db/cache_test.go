package db

import "testing"

func TestBlockCacheEvictsLeastRecentlyUsed(t *testing.T) {
	cache := NewBlockCache(6)
	a := CacheKey{FileID: 1, Offset: 0}
	b := CacheKey{FileID: 1, Offset: 4}
	c := CacheKey{FileID: 2, Offset: 0}
	cache.Put(a, []byte("aaa"))
	cache.Put(b, []byte("bbb"))
	if _, ok := cache.Get(a); !ok {
		t.Fatal("expected cache hit")
	}
	cache.Put(c, []byte("ccc"))
	if _, ok := cache.Get(b); ok {
		t.Fatal("least recently used entry was not evicted")
	}
	if _, ok := cache.Get(a); !ok {
		t.Fatal("recently used entry was evicted")
	}
	cache.RemoveFile(1)
	if _, ok := cache.Get(a); ok {
		t.Fatal("file entries were not removed")
	}
}

func TestShardedCacheRoutesAndRemovesFile(t *testing.T) {
	cache := NewShardedCache(64, 4)
	cache.PutBlock(7, 11, []byte("first"))
	cache.PutBlock(8, 22, []byte("second"))
	if got, ok := cache.GetBlock(7, 11); !ok || string(got) != "first" {
		t.Fatalf("first cache lookup = %q, %v", got, ok)
	}
	cache.RemoveFile(7)
	if _, ok := cache.GetBlock(7, 11); ok {
		t.Fatal("removed file remained in a cache shard")
	}
	if got, ok := cache.GetBlock(8, 22); !ok || string(got) != "second" {
		t.Fatalf("unrelated cache entry = %q, %v", got, ok)
	}
}
