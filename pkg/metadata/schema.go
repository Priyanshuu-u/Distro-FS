package metadata

import (
	"time"

	"distro-fs/pkg/model"
)

type FSState struct {
	Files      map[string]*model.FileMetadata `json:"files"`
	Chunks     map[string]*model.ChunkInfo    `json:"chunks"`
	Nodes      map[string]*model.NodeInfo     `json:"nodes"`
	Namespaces map[string]*Namespace          `json:"namespaces"`
	Version    int64                          `json:"version"`
}

type Namespace struct {
	Name      string     `json:"name"`
	Owner     string     `json:"owner"`
	Quota     int64      `json:"quota"`
	Used      int64      `json:"used"`
	CreatedAt time.Time  `json:"created_at"`
	ACL       []ACLEntry `json:"acl"`
}

type ACLEntry struct {
	Principal  string `json:"principal"`
	Permission string `json:"permission"`
}

type FileVersion struct {
	FileID    string              `json:"file_id"`
	Version   int                `json:"version"`
	Metadata  *model.FileMetadata `json:"metadata"`
	CreatedAt time.Time           `json:"created_at"`
	Parent    int                 `json:"parent"`
}

type ChunkFingerprint struct {
	Hash      string    `json:"hash"`
	ChunkID   string    `json:"chunk_id"`
	RefCount  int       `json:"ref_count"`
	Size      int64     `json:"size"`
	CreatedAt time.Time `json:"created_at"`
}

func NewFSState() *FSState {
	return &FSState{
		Files:      make(map[string]*model.FileMetadata),
		Chunks:     make(map[string]*model.ChunkInfo),
		Nodes:      make(map[string]*model.NodeInfo),
		Namespaces: make(map[string]*Namespace),
		Version:    1,
	}
}
