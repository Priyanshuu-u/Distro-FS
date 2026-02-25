package integration

import (
	"encoding/json"
	"testing"
	"time"

	"distro-fs/pkg/metadata"
	"distro-fs/pkg/model"
	"distro-fs/pkg/raft"
)

func TestRaftToMetadataPersistence(t *testing.T) {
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
	leader := nodes[leaderID]

	file := model.FileMetadata{
		FileID:               "int-file-1",
		Name:                 "integration.bin",
		Size:                 1024,
		ChunkSize:            256,
		ReplicationFactor:    3,
		CreatedAtUnix:        time.Now().Unix(),
		ModifiedAtUnix:       time.Now().Unix(),
		CompressionAlgorithm: "none",
	}
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("marshal file: %v", err)
	}
	if _, _, ok := leader.Propose("create_file", raw); !ok {
		t.Fatal("leader rejected create_file proposal")
	}

	waitForFileInQuorum(t, machines, file.FileID, 3*time.Second)

	store, err := metadata.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("new metadata store: %v", err)
	}
	defer store.Close()

	if err := store.SaveState(machines[leaderID].State()); err != nil {
		t.Fatalf("save state: %v", err)
	}
	loaded, err := store.LoadState()
	if err != nil {
		t.Fatalf("load state: %v", err)
	}
	if _, ok := loaded.Files[file.FileID]; !ok {
		t.Fatalf("expected file %s in persisted state", file.FileID)
	}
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

func waitForFileInQuorum(t *testing.T, machines map[string]*raft.FSStateMachine, fileID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		committed := 0
		for _, sm := range machines {
			if _, ok := sm.State().Files[fileID]; ok {
				committed++
			}
		}
		if committed >= 2 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("file %s not committed to quorum", fileID)
}
