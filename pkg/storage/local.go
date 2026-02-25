package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

type LocalStorage struct {
	root string
}

func NewLocalStorage(root string) (*LocalStorage, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &LocalStorage{root: root}, nil
}

func (s *LocalStorage) chunkPath(chunkID string) string {
	return filepath.Join(s.root, chunkID+".chunk")
}

func (s *LocalStorage) StoreChunk(chunkID string, data []byte) error {
	return os.WriteFile(s.chunkPath(chunkID), data, 0o600)
}

func (s *LocalStorage) GetChunk(chunkID string) ([]byte, error) {
	return os.ReadFile(s.chunkPath(chunkID))
}

func (s *LocalStorage) DeleteChunk(chunkID string) error {
	err := os.Remove(s.chunkPath(chunkID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *LocalStorage) ListChunks() ([]string, error) {
	items, err := os.ReadDir(s.root)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if item.IsDir() {
			continue
		}
		name := item.Name()
		if strings.HasSuffix(name, ".chunk") {
			out = append(out, strings.TrimSuffix(name, ".chunk"))
		}
	}
	return out, nil
}

func (s *LocalStorage) GetSpaceInfo() (int64, int64, error) {
	var used int64
	err := filepath.WalkDir(s.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		used += fi.Size()
		return nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("walk storage: %w", err)
	}

	// Conservative local dev default cap.
	const total = int64(1 << 40) // 1 TiB
	return total, used, nil
}
