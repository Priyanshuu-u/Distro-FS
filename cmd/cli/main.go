package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"distro-fs/pkg/chunk"
	"distro-fs/pkg/erasure"
	"distro-fs/pkg/model"
	pb "distro-fs/proto/gen"

	"github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

var (
	masterAddr     string
	masterGRPCAddr string
	protocol       string
	authUser       string
	authNamespace  string
	httpClient     = &http.Client{Timeout: 30 * time.Second}
)

func main() {
	root := &cobra.Command{
		Use:   "distro-fs",
		Short: "DistroFS CLI",
	}
	root.PersistentFlags().StringVar(&masterAddr, "master", "http://localhost:8081", "master base URL")
	root.PersistentFlags().StringVar(&masterGRPCAddr, "master-grpc", "localhost:8080", "master gRPC address")
	root.PersistentFlags().StringVar(&protocol, "protocol", "http", "control plane protocol: http|grpc")
	root.PersistentFlags().StringVar(&authUser, "user", "", "auth user")
	root.PersistentFlags().StringVar(&authNamespace, "namespace", "", "auth namespace")

	root.AddCommand(uploadCmd())
	root.AddCommand(downloadCmd())
	root.AddCommand(listCmd())
	root.AddCommand(deleteCmd())
	root.AddCommand(statusCmd())

	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

func uploadCmd() *cobra.Command {
	var (
		chunkSize    int64
		replication  int
		erasure      bool
		dataShards   int
		parityShards int
	)
	cmd := &cobra.Command{
		Use:   "upload <path>",
		Short: "Upload a file",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			path := args[0]
			info, err := os.Stat(path)
			if err != nil {
				log.Fatalf("stat file: %v", err)
			}
			if chunkSize <= 0 {
				chunkSize = 64 * 1024 * 1024
			}

			plan, err := requestUploadPlan(filepath.Base(path), info.Size(), chunkSize, replication, erasure, dataShards, parityShards)
			if err != nil {
				log.Fatalf("upload-plan: %v", err)
			}

			file, err := os.Open(path)
			if err != nil {
				log.Fatalf("open file: %v", err)
			}
			defer file.Close()

			bar := progressbar.DefaultBytes(info.Size(), "Uploading")
			chunker := chunk.NewChunker(file, int(chunkSize))

			for _, alloc := range plan.ChunkAllocations {
				data, _, err := chunker.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					log.Fatalf("read chunk: %v", err)
				}

				if erasure {
					erAlloc := erasureAllocation{
						FileID:          plan.FileID,
						ChunkID:         alloc.ChunkID,
						ChunkIndex:      alloc.ChunkIndex,
						TargetAddresses: alloc.TargetAddresses,
					}
					if err := uploadErasureChunk(erAlloc, data, dataShards, parityShards); err != nil {
						log.Fatalf("erasure upload: %v", err)
					}
				} else {
					sent := 0
					for _, addr := range alloc.TargetAddresses {
						if err := uploadChunkGRPC(addr, alloc.ChunkID, plan.FileID, int32(alloc.ChunkIndex), data); err == nil {
							sent++
						}
					}
					if sent == 0 {
						log.Fatalf("chunk %s failed on all replicas", alloc.ChunkID)
					}
				}

				_ = bar.Add(len(data))
			}

			fmt.Printf("\nUpload complete. File ID: %s\n", plan.FileID)
		},
	}

	cmd.Flags().Int64Var(&chunkSize, "chunk-size", 64*1024*1024, "chunk size in bytes")
	cmd.Flags().IntVar(&replication, "replication", 3, "replication factor")
	cmd.Flags().BoolVar(&erasure, "erasure", false, "use erasure coding")
	cmd.Flags().IntVar(&dataShards, "data-shards", 4, "erasure data shards")
	cmd.Flags().IntVar(&parityShards, "parity-shards", 2, "erasure parity shards")
	return cmd
}

func downloadCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "download <file-id> <destination>",
		Short: "Download a file",
		Args:  cobra.ExactArgs(2),
		Run: func(cmd *cobra.Command, args []string) {
			fileID := args[0]
			dest := args[1]

			meta, err := getFileMetadata(fileID)
			if err != nil {
				log.Fatalf("get file metadata: %v", err)
			}

			sort.Slice(meta.Chunks, func(i, j int) bool {
				return meta.Chunks[i].ChunkIndex < meta.Chunks[j].ChunkIndex
			})

			out, err := os.Create(dest)
			if err != nil {
				log.Fatalf("create destination: %v", err)
			}
			defer out.Close()

			bar := progressbar.DefaultBytes(meta.Size, "Downloading")
			for _, ch := range meta.Chunks {
				if ch.IsErasureCoded {
					data, err := downloadErasureChunk(ch)
					if err != nil {
						log.Fatalf("erasure download: %v", err)
					}
					if _, err := out.Write(data); err != nil {
						log.Fatalf("write chunk: %v", err)
					}
					_ = bar.Add(len(data))
					continue
				}
				var data []byte
				for _, replica := range ch.Replicas {
					data, err = downloadChunkGRPC(replica.Address, ch.ChunkID)
					if err == nil {
						break
					}
				}
				if len(data) == 0 {
					log.Fatalf("failed to fetch chunk %s", ch.ChunkID)
				}
				if _, err := out.Write(data); err != nil {
					log.Fatalf("write chunk: %v", err)
				}
				_ = bar.Add(len(data))
			}

			fmt.Printf("\nDownload complete: %s\n", dest)
		},
	}
	return cmd
}

func listCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List files",
		Run: func(cmd *cobra.Command, args []string) {
			files, err := listFiles()
			if err != nil {
				log.Fatalf("list files: %v", err)
			}
			fmt.Printf("Files: %d\n", len(files))
			for _, f := range files {
				fmt.Printf("- %s  %s  (%d bytes, %d chunks)\n", f.FileID, f.Name, f.Size, len(f.Chunks))
			}
		},
	}
}

func deleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <file-id>",
		Short: "Delete file metadata",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			id := args[0]
			if err := deleteFile(id); err != nil {
				log.Fatalf("delete file: %v", err)
			}
			fmt.Printf("Deleted file %s\n", id)
		},
	}
}

func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Cluster status",
		Run: func(cmd *cobra.Command, args []string) {
			statusJSON, err := status()
			if err != nil {
				log.Fatalf("status: %v", err)
			}
			fmt.Println(statusJSON)
		},
	}
}

type uploadPlan struct {
	FileID           string `json:"file_id"`
	ChunkAllocations []struct {
		ChunkID         string   `json:"chunk_id"`
		ChunkIndex      int      `json:"chunk_index"`
		TargetNodes     []string `json:"target_nodes"`
		TargetAddresses []string `json:"target_addresses"`
	} `json:"chunk_allocations"`
}

type erasureAllocation struct {
	FileID          string
	ChunkID         string
	ChunkIndex      int
	TargetAddresses []string
}

func requestUploadPlan(filename string, fileSize, chunkSize int64, replication int, erasure bool, dataShards, parityShards int) (*uploadPlan, error) {
	if strings.EqualFold(protocol, "grpc") {
		conn, err := grpc.NewClient(masterGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		client := pb.NewMasterServiceClient(conn)
		ctx, cancel := context.WithTimeout(authContext(context.Background()), 15*time.Second)
		defer cancel()
		resp, err := client.UploadFile(ctx, &pb.UploadRequest{
			Filename:          filename,
			FileSize:          fileSize,
			ChunkSize:         chunkSize,
			ReplicationFactor: int32(replication),
			UseErasureCoding:  erasure,
		})
		if err != nil {
			return nil, err
		}
		out := &uploadPlan{FileID: resp.GetFileId()}
		out.ChunkAllocations = make([]struct {
			ChunkID         string   `json:"chunk_id"`
			ChunkIndex      int      `json:"chunk_index"`
			TargetNodes     []string `json:"target_nodes"`
			TargetAddresses []string `json:"target_addresses"`
		}, 0, len(resp.GetChunkAllocations()))
		for _, a := range resp.GetChunkAllocations() {
			out.ChunkAllocations = append(out.ChunkAllocations, struct {
				ChunkID         string   `json:"chunk_id"`
				ChunkIndex      int      `json:"chunk_index"`
				TargetNodes     []string `json:"target_nodes"`
				TargetAddresses []string `json:"target_addresses"`
			}{
				ChunkID:         a.GetChunkId(),
				ChunkIndex:      int(a.GetChunkIndex()),
				TargetNodes:     a.GetTargetNodes(),
				TargetAddresses: a.GetTargetAddresses(),
			})
		}
		return out, nil
	}

	payload := map[string]any{
		"filename":           filename,
		"file_size":          fileSize,
		"chunk_size":         chunkSize,
		"replication_factor": replication,
		"use_erasure_coding": erasure,
		"data_shards":        dataShards,
		"parity_shards":      parityShards,
		"metadata":           map[string]string{},
	}
	raw, _ := json.Marshal(payload)
	httpReq, _ := http.NewRequest(http.MethodPost, strings.TrimRight(masterAddr, "/")+"/v1/files/upload-plan", strings.NewReader(string(raw)))
	httpReq.Header.Set("Content-Type", "application/json")
	applyAuthHeaders(httpReq)
	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("upload-plan failed: %s", strings.TrimSpace(string(body)))
	}
	var plan uploadPlan
	if err := json.NewDecoder(resp.Body).Decode(&plan); err != nil {
		return nil, err
	}
	return &plan, nil
}

func getFileMetadata(fileID string) (*model.FileMetadata, error) {
	if strings.EqualFold(protocol, "grpc") {
		conn, err := grpc.NewClient(masterGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		client := pb.NewMasterServiceClient(conn)
		ctx, cancel := context.WithTimeout(authContext(context.Background()), 10*time.Second)
		defer cancel()
		meta, err := client.GetFileInfo(ctx, &pb.FileInfoRequest{FileId: fileID})
		if err != nil {
			return nil, err
		}
		return protoToModelFile(meta), nil
	}

	url := strings.TrimRight(masterAddr, "/") + "/v1/files/" + fileID
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	applyAuthHeaders(req)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("metadata request failed: %s", strings.TrimSpace(string(body)))
	}
	var meta model.FileMetadata
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func listFiles() ([]model.FileMetadata, error) {
	if strings.EqualFold(protocol, "grpc") {
		conn, err := grpc.NewClient(masterGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		client := pb.NewMasterServiceClient(conn)
		ctx, cancel := context.WithTimeout(authContext(context.Background()), 10*time.Second)
		defer cancel()
		resp, err := client.ListFiles(ctx, &pb.ListRequest{})
		if err != nil {
			return nil, err
		}
		out := make([]model.FileMetadata, 0, len(resp.GetFiles()))
		for _, f := range resp.GetFiles() {
			out = append(out, *protoToModelFile(f))
		}
		return out, nil
	}
	req, _ := http.NewRequest(http.MethodGet, strings.TrimRight(masterAddr, "/")+"/v1/files", nil)
	applyAuthHeaders(req)
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var payload struct {
		Files []model.FileMetadata `json:"files"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Files, nil
}

func deleteFile(fileID string) error {
	if strings.EqualFold(protocol, "grpc") {
		conn, err := grpc.NewClient(masterGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		client := pb.NewMasterServiceClient(conn)
		ctx, cancel := context.WithTimeout(authContext(context.Background()), 10*time.Second)
		defer cancel()
		resp, err := client.DeleteFile(ctx, &pb.DeleteRequest{FileId: fileID})
		if err != nil {
			return err
		}
		if !resp.GetSuccess() {
			return fmt.Errorf("delete failed")
		}
		return nil
	}
	req, _ := http.NewRequest(http.MethodDelete, strings.TrimRight(masterAddr, "/")+"/v1/files/"+fileID, nil)
	applyAuthHeaders(req)
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("delete failed: %s", strings.TrimSpace(string(body)))
	}
	return nil
}

func status() (string, error) {
	if strings.EqualFold(protocol, "grpc") {
		conn, err := grpc.NewClient(masterGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return "", err
		}
		defer conn.Close()
		client := pb.NewMasterServiceClient(conn)
		ctx, cancel := context.WithTimeout(authContext(context.Background()), 10*time.Second)
		defer cancel()
		resp, err := client.GetClusterStatus(ctx, &pb.ClusterStatusRequest{})
		if err != nil {
			return "", err
		}
		raw, _ := json.Marshal(map[string]any{
			"active_nodes": resp.GetActiveNodes(),
			"dead_nodes":   resp.GetDeadNodes(),
			"total_files":  resp.GetTotalFiles(),
			"total_chunks": resp.GetTotalChunks(),
			"used_space":   resp.GetUsedSpace(),
			"total_space":  resp.GetTotalSpace(),
		})
		return string(raw), nil
	}
	resp, err := httpClient.Get(strings.TrimRight(masterAddr, "/") + "/v1/status")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body), nil
}

func uploadChunkGRPC(addr, chunkID, fileID string, chunkIndex int32, data []byte) error {
	conn, err := grpc.NewClient(normalizeRPCAddress(addr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewWorkerServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := client.StoreChunk(ctx)
	if err != nil {
		return err
	}
	if err := stream.Send(&pb.StoreChunkRequest{
		Data: &pb.StoreChunkRequest_Metadata{
			Metadata: &pb.ChunkMetadata{
				ChunkId:    chunkID,
				FileId:     fileID,
				ChunkIndex: chunkIndex,
				Size:       int64(len(data)),
			},
		},
	}); err != nil {
		return err
	}
	const batch = 1024 * 1024
	for i := 0; i < len(data); i += batch {
		end := i + batch
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&pb.StoreChunkRequest{
			Data: &pb.StoreChunkRequest_ChunkData{ChunkData: data[i:end]},
		}); err != nil {
			return err
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

func downloadChunkGRPC(addr, chunkID string) ([]byte, error) {
	addr, _ = decodeShardAddress(addr)
	conn, err := grpc.NewClient(normalizeRPCAddress(addr), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := pb.NewWorkerServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := client.GetChunk(ctx, &pb.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		return nil, err
	}
	var data []byte
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		data = append(data, resp.GetChunkData()...)
	}
	return data, nil
}

func normalizeRPCAddress(addr string) string {
	if strings.Contains(addr, "://") {
		addr = strings.TrimPrefix(strings.TrimPrefix(addr, "http://"), "https://")
	}
	return addr
}

func shardKey(chunkID string, shard int) string {
	return fmt.Sprintf("%s-shard-%d", chunkID, shard)
}

func decodeShardAddress(addr string) (string, int) {
	parts := strings.Split(addr, "|shard=")
	if len(parts) != 2 {
		return addr, -1
	}
	idx, err := strconv.Atoi(parts[1])
	if err != nil {
		return parts[0], -1
	}
	return parts[0], idx
}

func uploadErasureChunk(alloc erasureAllocation, data []byte, dataShards, parityShards int) error {
	enc, err := erasure.NewEncoder(dataShards, parityShards)
	if err != nil {
		return err
	}
	shards, _, err := enc.Encode(data)
	if err != nil {
		return err
	}
	if len(shards) != len(alloc.TargetAddresses) {
		return fmt.Errorf("shard count mismatch: %d != %d", len(shards), len(alloc.TargetAddresses))
	}
	for i, addr := range alloc.TargetAddresses {
		baseAddr, shardIdx := decodeShardAddress(addr)
		if shardIdx < 0 {
			shardIdx = i
		}
		shardID := shardKey(alloc.ChunkID, shardIdx)
		if err := uploadChunkGRPC(baseAddr, shardID, alloc.FileID, int32(alloc.ChunkIndex), shards[i]); err != nil {
			return err
		}
	}
	return nil
}

func downloadErasureChunk(ch model.ChunkInfo) ([]byte, error) {
	dataShards := ch.ErasureDataShards
	parityShards := ch.ErasureParityShards
	if dataShards <= 0 {
		dataShards = 4
	}
	if parityShards <= 0 {
		parityShards = 2
	}
	total := dataShards + parityShards
	shards := make([][]byte, total)
	available := 0

	for _, replica := range ch.Replicas {
		baseAddr, shardIdx := decodeShardAddress(replica.Address)
		if shardIdx < 0 || shardIdx >= total {
			continue
		}
		shardID := shardKey(ch.ChunkID, shardIdx)
		data, err := downloadChunkGRPC(baseAddr, shardID)
		if err != nil {
			continue
		}
		shards[shardIdx] = data
		available++
		if available >= dataShards {
			break
		}
	}
	if available < dataShards {
		return nil, fmt.Errorf("not enough shards: %d/%d", available, dataShards)
	}
	enc, err := erasure.NewEncoder(dataShards, parityShards)
	if err != nil {
		return nil, err
	}
	decoded, err := enc.Decode(shards, int(ch.Size))
	if err != nil {
		return nil, err
	}
	return decoded, nil
}

func protoToModelFile(in *pb.FileMetadata) *model.FileMetadata {
	if in == nil {
		return nil
	}
	chunks := make([]model.ChunkInfo, 0, len(in.GetChunks()))
	for _, c := range in.GetChunks() {
		replicas := make([]model.ReplicaLocation, 0, len(c.GetReplicas()))
		for _, r := range c.GetReplicas() {
			replicas = append(replicas, model.ReplicaLocation{
				NodeID:       r.GetNodeId(),
				Address:      r.GetAddress(),
				LastVerified: r.GetLastVerifiedUnix(),
			})
		}
		chunks = append(chunks, model.ChunkInfo{
			ChunkID:             c.GetChunkId(),
			ChunkIndex:          int(c.GetChunkIndex()),
			Size:                c.GetSize(),
			Checksum:            c.GetChecksum(),
			Replicas:            replicas,
			IsErasureCoded:      c.GetIsErasureCoded(),
			ErasureDataShards:   int(c.GetErasureDataShards()),
			ErasureParityShards: int(c.GetErasureParityShards()),
		})
	}
	return &model.FileMetadata{
		FileID:               in.GetFileId(),
		Name:                 in.GetName(),
		Path:                 in.GetPath(),
		Size:                 in.GetSize(),
		ChunkSize:            in.GetChunkSize(),
		Chunks:               chunks,
		CreatedAtUnix:        in.GetCreatedAtUnix(),
		ModifiedAtUnix:       in.GetModifiedAtUnix(),
		Version:              int(in.GetVersion()),
		Owner:                in.GetOwner(),
		Tags:                 in.GetTags(),
		Metadata:             in.GetMetadata(),
		IsDeduplicated:       in.GetIsDeduplicated(),
		IsCompressed:         in.GetIsCompressed(),
		IsEncrypted:          in.GetIsEncrypted(),
		CompressionAlgorithm: in.GetCompressionAlgorithm(),
	}
}

func authContext(ctx context.Context) context.Context {
	if authUser == "" && authNamespace == "" {
		return ctx
	}
	md := metadata.New(map[string]string{})
	if authUser != "" {
		md.Set("x-user", authUser)
	}
	if authNamespace != "" {
		md.Set("x-namespace", authNamespace)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func applyAuthHeaders(req *http.Request) {
	if authUser != "" {
		req.Header.Set("X-User", authUser)
	}
	if authNamespace != "" {
		req.Header.Set("X-Namespace", authNamespace)
	}
}
