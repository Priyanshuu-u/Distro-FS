package raft

import (
	"encoding/json"
	"fmt"
	"sync"

	"distro-fs/pkg/metadata"
	"distro-fs/pkg/model"
)

type FSStateMachine struct {
	mu    sync.RWMutex
	state *metadata.FSState
}

func NewFSStateMachine() *FSStateMachine {
	return &FSStateMachine{state: metadata.NewFSState()}
}

func (f *FSStateMachine) Apply(commandType string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch commandType {
	case "create_file":
		var file model.FileMetadata
		if err := json.Unmarshal(data, &file); err != nil {
			return err
		}
		f.state.Files[file.FileID] = &file
	case "delete_file":
		var p struct {
			FileID string `json:"file_id"`
		}
		if err := json.Unmarshal(data, &p); err != nil {
			return err
		}
		delete(f.state.Files, p.FileID)
	case "register_node", "update_node":
		var node model.NodeInfo
		if err := json.Unmarshal(data, &node); err != nil {
			return err
		}
		f.state.Nodes[node.NodeID] = &node
	case "upsert_namespace":
		var ns metadata.Namespace
		if err := json.Unmarshal(data, &ns); err != nil {
			return err
		}
		if ns.Name == "" {
			return fmt.Errorf("namespace name required")
		}
		f.state.Namespaces[ns.Name] = &ns
	default:
		return fmt.Errorf("unsupported command type: %s", commandType)
	}

	f.state.Version++
	return nil
}

func (f *FSStateMachine) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return json.Marshal(f.state)
}

func (f *FSStateMachine) Restore(snapshot []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	var state metadata.FSState
	if err := json.Unmarshal(snapshot, &state); err != nil {
		return err
	}
	f.state = &state
	return nil
}

func (f *FSStateMachine) State() *metadata.FSState {
	f.mu.RLock()
	defer f.mu.RUnlock()

	copyState := metadata.NewFSState()
	copyState.Version = f.state.Version
	for k, v := range f.state.Files {
		c := *v
		copyState.Files[k] = &c
	}
	for k, v := range f.state.Nodes {
		c := *v
		copyState.Nodes[k] = &c
	}
	for k, v := range f.state.Chunks {
		c := *v
		copyState.Chunks[k] = &c
	}
	for k, v := range f.state.Namespaces {
		c := *v
		copyState.Namespaces[k] = &c
	}
	return copyState
}
