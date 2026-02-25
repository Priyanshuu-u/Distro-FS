package storage

import (
	"bytes"
	"testing"
)

func TestLRUEviction(t *testing.T) {
	c := NewLRUCache(5)
	c.Put("a", []byte("123"))
	c.Put("b", []byte("45"))
	c.Put("c", []byte("6"))

	if _, ok := c.Get("a"); ok {
		t.Fatal("expected a to be evicted")
	}
	if got, ok := c.Get("c"); !ok || !bytes.Equal(got, []byte("6")) {
		t.Fatal("expected c to be present")
	}
}
