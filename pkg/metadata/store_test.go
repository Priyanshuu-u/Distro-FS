package metadata

import "testing"

func TestStoreSaveLoad(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	defer store.Close()

	state := NewFSState()
	state.Version = 42
	if err := store.SaveState(state); err != nil {
		t.Fatalf("save: %v", err)
	}

	loaded, err := store.LoadState()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded.Version != 42 {
		t.Fatalf("expected version 42, got %d", loaded.Version)
	}
}
