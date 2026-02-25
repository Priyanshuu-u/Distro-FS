package benchmark

import (
	"bytes"
	"fmt"
	"testing"

	"distro-fs/pkg/storage"
)

func BenchmarkUploadThroughput(b *testing.B) {
	local, err := storage.NewLocalStorage(b.TempDir())
	if err != nil {
		b.Fatalf("new local storage: %v", err)
	}
	cache := storage.NewLRUCache(64 << 20) // 64 MiB

	payload := bytes.Repeat([]byte("x"), 4<<20) // 4 MiB per op
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		chunkID := fmt.Sprintf("bench-%d", i)
		if err := local.StoreChunk(chunkID, payload); err != nil {
			b.Fatalf("store chunk: %v", err)
		}
		cache.Put(chunkID, payload)

		if _, ok := cache.Get(chunkID); !ok {
			b.Fatalf("cache miss for %s", chunkID)
		}
		if _, err := local.GetChunk(chunkID); err != nil {
			b.Fatalf("get chunk: %v", err)
		}
	}
}
