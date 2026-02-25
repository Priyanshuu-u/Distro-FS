package raft

import (
	"encoding/json"
	"testing"
	"time"

	"distro-fs/pkg/model"
)

func TestLeaderElectionAndReplication(t *testing.T) {
	transport := NewLocalTransport()

	nodes := make(map[string]*Node, 3)
	machines := make(map[string]*FSStateMachine, 3)
	ids := []string{"n1", "n2", "n3"}

	for _, id := range ids {
		peers := make([]string, 0, 2)
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		sm := NewFSStateMachine()
		node := NewNode(Config{
			NodeID:            id,
			Peers:             peers,
			ElectionMin:       120 * time.Millisecond,
			ElectionMax:       220 * time.Millisecond,
			HeartbeatInterval: 40 * time.Millisecond,
		}, transport, sm)
		transport.Register(id, node)
		nodes[id] = node
		machines[id] = sm
	}

	for _, n := range nodes {
		n.Start()
		defer n.Stop()
	}

	leaderID := waitForLeader(t, nodes, 4*time.Second)
	leader := nodes[leaderID]

	file := model.FileMetadata{
		FileID:   "f-1",
		Name:     "test.txt",
		Size:     10,
		ChunkSize: 4,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	_, _, ok := leader.Propose("create_file", raw)
	if !ok {
		t.Fatal("leader rejected proposal")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		committed := 0
		for _, sm := range machines {
			state := sm.State()
			if _, ok := state.Files["f-1"]; ok {
				committed++
			}
		}
		if committed >= 2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("command was not replicated to quorum")
}

func TestSingleNodeCommitsLocally(t *testing.T) {
	transport := NewLocalTransport()
	sm := NewFSStateMachine()
	node := NewNode(Config{
		NodeID:            "n1",
		Peers:             nil,
		ElectionMin:       80 * time.Millisecond,
		ElectionMax:       120 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
	}, transport, sm)
	transport.Register("n1", node)
	node.Start()
	defer node.Stop()

	leaderID := waitForLeader(t, map[string]*Node{"n1": node}, 2*time.Second)
	if leaderID != "n1" {
		t.Fatalf("expected n1 leader, got %s", leaderID)
	}

	file := model.FileMetadata{
		FileID:    "single-node-file",
		Name:      "single.txt",
		Size:      42,
		ChunkSize: 4,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if _, _, ok := node.Propose("create_file", raw); !ok {
		t.Fatal("single-node leader rejected proposal")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		state := sm.State()
		if _, ok := state.Files[file.FileID]; ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("single-node proposal was not committed")
}

func waitForLeader(t *testing.T, nodes map[string]*Node, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range nodes {
			_, state := n.State()
			if state == StateLeader {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("leader not elected in time")
	return ""
}
