package consistent_hash

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
)

const DefaultVirtualNodes = 150

type HashRing struct {
	mu           sync.RWMutex
	points       []uint32
	owners       map[uint32]string
	nodeSet      map[string]struct{}
	virtualNodes int
}

func NewHashRing(virtualNodes int) *HashRing {
	if virtualNodes <= 0 {
		virtualNodes = DefaultVirtualNodes
	}
	return &HashRing{
		points:       make([]uint32, 0),
		owners:       make(map[uint32]string),
		nodeSet:      make(map[string]struct{}),
		virtualNodes: virtualNodes,
	}
}

func (h *HashRing) AddNode(nodeID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, ok := h.nodeSet[nodeID]; ok {
		return
	}
	h.nodeSet[nodeID] = struct{}{}

	for i := 0; i < h.virtualNodes; i++ {
		key := fmt.Sprintf("%s#%d", nodeID, i)
		hash := h.hash(key)
		h.points = append(h.points, hash)
		h.owners[hash] = nodeID
	}
	sort.Slice(h.points, func(i, j int) bool { return h.points[i] < h.points[j] })
}

func (h *HashRing) RemoveNode(nodeID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, ok := h.nodeSet[nodeID]; !ok {
		return
	}
	delete(h.nodeSet, nodeID)

	filtered := make([]uint32, 0, len(h.points))
	for _, point := range h.points {
		if h.owners[point] == nodeID {
			delete(h.owners, point)
			continue
		}
		filtered = append(filtered, point)
	}
	h.points = filtered
}

func (h *HashRing) GetNode(key string) string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.points) == 0 {
		return ""
	}
	hash := h.hash(key)
	idx := sort.Search(len(h.points), func(i int) bool {
		return h.points[i] >= hash
	})
	if idx == len(h.points) {
		idx = 0
	}
	return h.owners[h.points[idx]]
}

func (h *HashRing) GetNodes(key string, count int) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.points) == 0 || count <= 0 {
		return nil
	}
	if count > len(h.nodeSet) {
		count = len(h.nodeSet)
	}

	hash := h.hash(key)
	idx := sort.Search(len(h.points), func(i int) bool {
		return h.points[i] >= hash
	})
	if idx == len(h.points) {
		idx = 0
	}

	seen := make(map[string]struct{}, count)
	out := make([]string, 0, count)
	for scanned := 0; scanned < len(h.points) && len(out) < count; scanned++ {
		point := h.points[(idx+scanned)%len(h.points)]
		node := h.owners[point]
		if _, ok := seen[node]; ok {
			continue
		}
		seen[node] = struct{}{}
		out = append(out, node)
	}
	return out
}

func (h *HashRing) NodeCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.nodeSet)
}

func (h *HashRing) hash(key string) uint32 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint32(sum[:4])
}
