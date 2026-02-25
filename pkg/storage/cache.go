package storage

import (
	"container/list"
	"sync"
)

type cacheItem struct {
	key  string
	data []byte
	size int64
}

type LRUCache struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	ll       *list.List
	items    map[string]*list.Element
}

func NewLRUCache(capacity int64) *LRUCache {
	return &LRUCache{
		capacity: capacity,
		ll:       list.New(),
		items:    make(map[string]*list.Element),
	}
}

func (c *LRUCache) Get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(elem)
	item := elem.Value.(*cacheItem)
	out := make([]byte, len(item.data))
	copy(out, item.data)
	return out, true
}

func (c *LRUCache) Put(key string, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		item := elem.Value.(*cacheItem)
		c.used -= item.size
		item.data = clone(data)
		item.size = int64(len(data))
		c.used += item.size
		c.ll.MoveToFront(elem)
		c.evict()
		return
	}

	item := &cacheItem{key: key, data: clone(data), size: int64(len(data))}
	elem := c.ll.PushFront(item)
	c.items[key] = elem
	c.used += item.size
	c.evict()
}

func (c *LRUCache) Remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return
	}
	item := elem.Value.(*cacheItem)
	c.used -= item.size
	delete(c.items, key)
	c.ll.Remove(elem)
}

func (c *LRUCache) evict() {
	for c.capacity > 0 && c.used > c.capacity {
		back := c.ll.Back()
		if back == nil {
			return
		}
		item := back.Value.(*cacheItem)
		delete(c.items, item.key)
		c.used -= item.size
		c.ll.Remove(back)
	}
}

func clone(in []byte) []byte {
	out := make([]byte, len(in))
	copy(out, in)
	return out
}
