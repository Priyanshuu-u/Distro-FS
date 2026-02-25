package storage

type Backend interface {
	StoreChunk(chunkID string, data []byte) error
	GetChunk(chunkID string) ([]byte, error)
	DeleteChunk(chunkID string) error
	ListChunks() ([]string, error)
	GetSpaceInfo() (total int64, used int64, err error)
}
