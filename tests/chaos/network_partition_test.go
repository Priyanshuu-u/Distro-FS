package chaos

import (
	"encoding/json"
	"testing"
	"time"

	"distro-fs/pkg/model"
	"distro-fs/pkg/raft"
)

func TestPartitionedFollowerDoesNotBlockQuorumCommit(t *testing.T) {
	transport := raft.NewLocalTransport()
	ids := []string{"n1", "n2", "n3"}

	nodes := map[string]*raft.Node{}
	machines := map[string]*raft.FSStateMachine{}
	for _, id := range ids {
		peers := make([]string, 0, 2)
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		sm := raft.NewFSStateMachine()
		node := raft.NewNode(raft.Config{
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

	leaderID := waitLeader(t, nodes, 4*time.Second)
	var victim string
	for _, id := range ids {
		if id != leaderID {
			victim = id
			break
		}
	}
	if victim == "" {
		t.Fatal("failed to select victim")
	}

	transport.Unregister(victim)
	nodes[victim].Stop()

	leader := nodes[leaderID]
	file := model.FileMetadata{
		FileID:    "chaos-file-1",
		Name:      "chaos.txt",
		Size:      64,
		ChunkSize: 32,
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if _, _, ok := leader.Propose("create_file", raw); !ok {
		leaderID = waitLeader(t, nodes, 3*time.Second)
		leader = nodes[leaderID]
		if _, _, ok := leader.Propose("create_file", raw); !ok {
			t.Fatal("unable to propose after partition")
		}
	}

	waitForQuorumCommit(t, machines, file.FileID, victim, 3*time.Second)
}

func waitLeader(t *testing.T, nodes map[string]*raft.Node, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, node := range nodes {
			_, state := node.State()
			if state == raft.StateLeader {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("leader not elected")
	return ""
}

func waitForQuorumCommit(t *testing.T, machines map[string]*raft.FSStateMachine, fileID string, excludedNode string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		committed := 0
		for nodeID, sm := range machines {
			if nodeID == excludedNode {
				continue
			}
			if _, ok := sm.State().Files[fileID]; ok {
				committed++
			}
		}
		if committed >= 2 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("file %s not committed on surviving quorum", fileID)
}
