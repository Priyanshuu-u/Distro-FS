package consistent_hash

import "testing"

func TestHashRing_GetNode(t *testing.T) {
	ring := NewHashRing(100)
	ring.AddNode("n1")
	ring.AddNode("n2")
	ring.AddNode("n3")

	node := ring.GetNode("chunk-123")
	if node == "" {
		t.Fatal("expected node assignment")
	}
}

func TestHashRing_GetNodesUnique(t *testing.T) {
	ring := NewHashRing(100)
	ring.AddNode("n1")
	ring.AddNode("n2")
	ring.AddNode("n3")

	nodes := ring.GetNodes("chunk-123", 3)
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}

	seen := map[string]bool{}
	for _, n := range nodes {
		if seen[n] {
			t.Fatalf("duplicate node returned: %s", n)
		}
		seen[n] = true
	}
}

func TestHashRing_RemoveNode(t *testing.T) {
	ring := NewHashRing(100)
	ring.AddNode("n1")
	ring.AddNode("n2")
	ring.AddNode("n3")
	ring.RemoveNode("n2")

	nodes := ring.GetNodes("chunk-123", 3)
	for _, n := range nodes {
		if n == "n2" {
			t.Fatal("removed node returned")
		}
	}
}
