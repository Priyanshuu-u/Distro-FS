package model

type ReplicaLocation struct {
	NodeID       string `json:"node_id"`
	Address      string `json:"address"`
	LastVerified int64  `json:"last_verified_unix"`
}

type ChunkInfo struct {
	ChunkID             string            `json:"chunk_id"`
	ChunkIndex          int               `json:"chunk_index"`
	Size                int64             `json:"size"`
	Checksum            string            `json:"checksum"`
	Replicas            []ReplicaLocation `json:"replicas"`
	IsErasureCoded      bool              `json:"is_erasure_coded"`
	ErasureDataShards   int               `json:"erasure_data_shards"`
	ErasureParityShards int               `json:"erasure_parity_shards"`
}

type FileMetadata struct {
	FileID                string            `json:"file_id"`
	Name                  string            `json:"name"`
	Path                  string            `json:"path"`
	Size                  int64             `json:"size"`
	ChunkSize             int64             `json:"chunk_size"`
	Chunks                []ChunkInfo       `json:"chunks"`
	CreatedAtUnix         int64             `json:"created_at_unix"`
	ModifiedAtUnix        int64             `json:"modified_at_unix"`
	Version               int               `json:"version"`
	Owner                 string            `json:"owner"`
	Tags                  []string          `json:"tags"`
	Metadata              map[string]string `json:"metadata"`
	IsDeduplicated        bool              `json:"is_deduplicated"`
	IsCompressed          bool              `json:"is_compressed"`
	IsEncrypted           bool              `json:"is_encrypted"`
	CompressionAlgorithm  string            `json:"compression_algorithm"`
	ReplicationFactor     int               `json:"replication_factor"`
	UseErasureCoding      bool              `json:"use_erasure_coding"`
	ErasureDataShards     int               `json:"erasure_data_shards"`
	ErasureParityShards   int               `json:"erasure_parity_shards"`
	EncryptedKeyReference string            `json:"encrypted_key_reference"`
}

type NodeInfo struct {
	NodeID             string            `json:"node_id"`
	Address            string            `json:"address"`
	NodeType           string            `json:"node_type"`
	Status             string            `json:"status"`
	TotalSpace         int64             `json:"total_space"`
	UsedSpace          int64             `json:"used_space"`
	LastHeartbeatUnix  int64             `json:"last_heartbeat_unix"`
	Labels             map[string]string `json:"labels"`
	Chunks             []string          `json:"chunks"`
	CPUUsage           float64           `json:"cpu_usage"`
	MemoryUsage        float64           `json:"memory_usage"`
	NetworkBandwidthBps int64            `json:"network_bandwidth_bps"`
}
