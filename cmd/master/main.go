package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"distro-fs/pkg/consistent_hash"
	"distro-fs/pkg/erasure"
	"distro-fs/pkg/metadata"
	"distro-fs/pkg/model"
	"distro-fs/pkg/observability"
	"distro-fs/pkg/raft"
	pb "distro-fs/proto/gen"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type masterServer struct {
	pb.UnimplementedMasterServiceServer

	id    string
	fsm   *raft.FSStateMachine
	raft  *raft.Node
	store *metadata.Store
	ring  *consistent_hash.HashRing
	mu    sync.RWMutex

	replicationStatus map[string]string

	rebalanceInterval  time.Duration
	gcInterval         time.Duration
	rebalanceThreshold float64
	rebalanceMaxMoves  int

	dataDir          string
	auditPath        string
	defaultNamespace string
	defaultQuota     int64
}

const (
	nodeHealthCheckInterval = 2 * time.Second
	nodeHeartbeatTimeout    = 10 * time.Second
	rpcTimeout              = 5 * time.Second
)

var (
	masterActiveNodes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_active_nodes",
		Help: "Active worker nodes.",
	})
	masterDeadNodes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_dead_nodes",
		Help: "Dead worker nodes.",
	})
	masterFilesTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_files_total",
		Help: "Total files in metadata.",
	})
	masterChunksTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_chunks_total",
		Help: "Total chunks in metadata.",
	})
	masterStorageUsed = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_storage_used_bytes",
		Help: "Total used storage bytes across workers.",
	})
	masterStorageTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_storage_total_bytes",
		Help: "Total storage bytes across workers.",
	})
	masterHTTPRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "distrofs_http_requests_total",
		Help: "HTTP requests handled by master.",
	}, []string{"path", "method", "code"})
	masterHTTPDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "distrofs_http_request_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"path", "method"})
)

type uploadPlanRequest struct {
	Filename          string            `json:"filename"`
	FileSize          int64             `json:"file_size"`
	ChunkSize         int64             `json:"chunk_size"`
	ReplicationFactor int               `json:"replication_factor"`
	UseErasureCoding  bool              `json:"use_erasure_coding"`
	DataShards        int               `json:"data_shards"`
	ParityShards      int               `json:"parity_shards"`
	Metadata          map[string]string `json:"metadata"`
}

type namespaceRequest struct {
	Name  string              `json:"name"`
	Owner string              `json:"owner"`
	Quota int64               `json:"quota"`
	ACL   []metadata.ACLEntry `json:"acl"`
}

type chunkAllocation struct {
	ChunkID         string   `json:"chunk_id"`
	ChunkIndex      int      `json:"chunk_index"`
	TargetNodes     []string `json:"target_nodes"`
	TargetAddresses []string `json:"target_addresses"`
}

type uploadPlanResponse struct {
	FileID           string            `json:"file_id"`
	ChunkAllocations []chunkAllocation `json:"chunk_allocations"`
}

func main() {
	var (
		id                 = flag.String("id", "master1", "master node id")
		grpcPort           = flag.Int("grpc-port", 8080, "grpc listen port")
		httpPort           = flag.Int("http-port", 8081, "http listen port")
		dataDir            = flag.String("data-dir", "./data/master", "metadata and state directory")
		raftPeers          = flag.String("raft-peers", "", "raft peers in id=host:port format, comma-separated")
		raftSnapshotThresh = flag.Uint64("raft-snapshot-threshold", 2048, "snapshot after N log entries")
		rebalanceInterval  = flag.Duration("rebalance-interval", 10*time.Minute, "rebalance interval")
		gcInterval         = flag.Duration("gc-interval", 15*time.Minute, "garbage collection interval")
		rebalanceThreshold = flag.Float64("rebalance-threshold", 0.15, "rebalance threshold ratio delta")
		rebalanceMaxMoves  = flag.Int("rebalance-max-moves", 8, "max chunk moves per rebalance cycle")
		defaultNamespace   = flag.String("default-namespace", "default", "default namespace")
		defaultQuota       = flag.Int64("default-quota", 0, "default namespace quota (0 = unlimited)")
	)
	flag.Parse()

	prometheus.MustRegister(
		masterActiveNodes,
		masterDeadNodes,
		masterFilesTotal,
		masterChunksTotal,
		masterStorageUsed,
		masterStorageTotal,
		masterHTTPRequests,
		masterHTTPDuration,
	)

	traceShutdown, err := observability.InitTracing("distrofs-master")
	if err != nil {
		log.Printf("tracing init failed: %v", err)
	}

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data dir: %v", err)
	}

	store, err := metadata.NewStore(filepath.Join(*dataDir, "metadata.db"))
	if err != nil {
		log.Fatalf("open metadata store: %v", err)
	}
	defer store.Close()

	fsm := raft.NewFSStateMachine()
	if state, err := store.LoadState(); err == nil {
		raw, _ := json.Marshal(state)
		if err := fsm.Restore(raw); err != nil {
			log.Printf("warning: restore state failed: %v", err)
		}
	} else if !errors.Is(err, metadata.ErrNotFound) {
		log.Printf("warning: load state failed: %v", err)
	}

	peerMap, peerIDs, err := parseRaftPeers(*raftPeers, *id)
	if err != nil {
		log.Fatalf("parse raft peers: %v", err)
	}
	raftDir := filepath.Join(*dataDir, "raft")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		log.Fatalf("create raft dir: %v", err)
	}
	raftStore, err := raft.NewBadgerStorage(filepath.Join(raftDir, "raft.db"))
	if err != nil {
		log.Fatalf("open raft store: %v", err)
	}
	defer raftStore.Close()

	var transport raft.Transport
	localTransport := raft.NewLocalTransport()
	if len(peerMap) > 0 {
		transport = raft.NewGRPCTransport(peerMap)
	} else {
		transport = localTransport
	}

	rn := raft.NewNode(raft.Config{
		NodeID:            *id,
		Peers:             peerIDs,
		Storage:           raftStore,
		SnapshotThreshold: *raftSnapshotThresh,
	}, transport, fsm)
	if len(peerMap) == 0 {
		localTransport.Register(*id, rn)
	}
	rn.Start()
	defer rn.Stop()

	ring := consistent_hash.NewHashRing(150)
	state := fsm.State()
	for nodeID, node := range state.Nodes {
		if node.NodeType == "worker" && node.Status != "dead" {
			ring.AddNode(nodeID)
		}
	}

	s := &masterServer{
		id:                 *id,
		fsm:                fsm,
		raft:               rn,
		store:              store,
		ring:               ring,
		replicationStatus:  make(map[string]string),
		rebalanceInterval:  *rebalanceInterval,
		gcInterval:         *gcInterval,
		rebalanceThreshold: *rebalanceThreshold,
		rebalanceMaxMoves:  *rebalanceMaxMoves,
		dataDir:            *dataDir,
		auditPath:          filepath.Join(*dataDir, "audit.log"),
		defaultNamespace:   *defaultNamespace,
		defaultQuota:       *defaultQuota,
	}

	s.ensureDefaultNamespace()
	s.reconcileNamespaceUsage()

	go s.persistenceLoop()
	go s.nodeHealthLoop()
	go s.startGRPC(*grpcPort)
	go s.metricsLoop()
	go s.rebalanceLoop()
	go s.gcLoop()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/v1/nodes/register", s.handleRegisterNode)
	mux.HandleFunc("/v1/nodes/heartbeat", s.handleHeartbeat)
	mux.HandleFunc("/v1/nodes", s.handleNodes)
	mux.HandleFunc("/v1/namespaces", s.handleNamespaces)
	mux.HandleFunc("/v1/namespaces/", s.handleNamespaceByName)
	mux.HandleFunc("/v1/files/upload-plan", s.handleUploadPlan)
	mux.HandleFunc("/v1/files", s.handleFiles)
	mux.HandleFunc("/v1/files/", s.handleFileByID)
	mux.HandleFunc("/v1/status", s.handleStatus)
	mux.Handle("/metrics", promhttp.Handler())

	addr := fmt.Sprintf(":%d", *httpPort)
	handler := metricsMiddleware(otelhttp.NewHandler(logRequest(mux), "master-http"))
	server := &http.Server{
		Addr:    addr,
		Handler: handler,
	}

	go func() {
		log.Printf("master %s listening on %s", *id, addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
	if traceShutdown != nil {
		_ = traceShutdown(ctx)
	}
}

func (s *masterServer) startGRPC(port int) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("grpc listen failed: %v", err)
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(256*1024*1024),
		grpc.MaxSendMsgSize(256*1024*1024),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	pb.RegisterRaftServiceServer(server, &raftRPCServer{raft: s.raft})
	pb.RegisterMasterServiceServer(server, s)
	log.Printf("master grpc listening on :%d", port)
	if err := server.Serve(lis); err != nil {
		log.Fatalf("grpc serve failed: %v", err)
	}
}

type raftRPCServer struct {
	pb.UnimplementedRaftServiceServer
	raft *raft.Node
}

func (r *raftRPCServer) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	resp := r.raft.HandleRequestVote(&raft.VoteRequest{
		Term:         uint64(req.GetTerm()),
		CandidateID:  req.GetCandidateId(),
		LastLogIndex: uint64(req.GetLastLogIndex()),
		LastLogTerm:  uint64(req.GetLastLogTerm()),
	})
	return &pb.VoteResponse{
		Term:        int64(resp.Term),
		VoteGranted: resp.VoteGranted,
	}, nil
}

func (r *raftRPCServer) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	entries := make([]raft.LogEntry, 0, len(req.GetEntries()))
	for _, entry := range req.GetEntries() {
		entries = append(entries, raft.LogEntry{
			Index:       uint64(entry.GetIndex()),
			Term:        uint64(entry.GetTerm()),
			CommandType: entry.GetCommandType(),
			Data:        entry.GetData(),
		})
	}
	resp := r.raft.HandleAppendEntries(&raft.AppendEntriesRequest{
		Term:         uint64(req.GetTerm()),
		LeaderID:     req.GetLeaderId(),
		PrevLogIndex: uint64(req.GetPrevLogIndex()),
		PrevLogTerm:  uint64(req.GetPrevLogTerm()),
		Entries:      entries,
		LeaderCommit: uint64(req.GetLeaderCommit()),
	})
	return &pb.AppendEntriesResponse{
		Term:       int64(resp.Term),
		Success:    resp.Success,
		MatchIndex: int64(resp.MatchIndex),
	}, nil
}

func (r *raftRPCServer) InstallSnapshot(stream pb.RaftService_InstallSnapshotServer) error {
	var meta raft.SnapshotMeta
	var data []byte
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if m := msg.GetMetadata(); m != nil {
			meta = raft.SnapshotMeta{
				LastIncludedIndex: uint64(m.GetLastIncludedIndex()),
				LastIncludedTerm:  uint64(m.GetLastIncludedTerm()),
			}
			continue
		}
		if chunk := msg.GetSnapshotData(); chunk != nil {
			data = append(data, chunk...)
		}
	}
	term := r.raft.HandleInstallSnapshot(meta, data)
	return stream.SendAndClose(&pb.InstallSnapshotResponse{Term: int64(term)})
}

func (s *masterServer) persistenceLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		state := s.fsm.State()
		if err := s.store.SaveState(state); err != nil {
			log.Printf("persist state error: %v", err)
		}
	}
}

func (s *masterServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	term, state := s.raft.State()
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id": s.id,
		"term":    term,
		"state":   state,
	})
}

func (s *masterServer) handleRegisterNode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req model.NodeInfo
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.NodeID == "" || req.Address == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "node_id and address are required"})
		return
	}

	req.NodeType = "worker"
	req.Status = "active"
	req.LastHeartbeatUnix = time.Now().Unix()
	if err := s.registerNode(req); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

func (s *masterServer) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req struct {
		NodeID     string   `json:"node_id"`
		TotalSpace int64    `json:"total_space"`
		UsedSpace  int64    `json:"used_space"`
		ChunkIDs   []string `json:"chunk_ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	if err := s.updateHeartbeat(req.NodeID, req.TotalSpace, req.UsedSpace, req.ChunkIDs); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

func (s *masterServer) handleUploadPlan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req uploadPlanRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	user, namespace := s.userNamespaceFromRequest(r)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		s.audit(user, namespace, "upload.plan", req.Filename, "denied", err.Error())
		return
	}
	if !hasPermission(ns, user, "write") {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
		s.audit(user, namespace, "upload.plan", req.Filename, "denied", "forbidden")
		return
	}
	if err := s.checkQuota(namespace, req.FileSize); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		s.audit(user, namespace, "upload.plan", req.Filename, "denied", err.Error())
		return
	}
	plan, err := s.planUpload(req, user, namespace)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		s.audit(user, namespace, "upload.plan", req.Filename, "error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, plan)
	s.audit(user, namespace, "upload.plan", plan.FileID, "ok", "")
}

func (s *masterServer) handleFiles(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		user, namespace := s.userNamespaceFromRequest(r)
		ns, err := s.getOrCreateNamespace(namespace)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		if !hasPermission(ns, user, "read") {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			return
		}
		files := s.listFiles(namespace)
		writeJSON(w, http.StatusOK, map[string]any{"files": files})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *masterServer) handleFileByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/files/")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "file id required"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		file, err := s.getFile(id)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		user, namespace := s.userNamespaceFromRequest(r)
		ns, err := s.getOrCreateNamespace(namespace)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		if !s.fileInNamespace(file, namespace) || !hasPermission(ns, user, "read") {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			return
		}
		writeJSON(w, http.StatusOK, file)
	case http.MethodDelete:
		user, namespace := s.userNamespaceFromRequest(r)
		ns, err := s.getOrCreateNamespace(namespace)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		if !hasPermission(ns, user, "write") {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			s.audit(user, namespace, "file.delete", id, "denied", "forbidden")
			return
		}
		if err := s.deleteFile(id, namespace); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			s.audit(user, namespace, "file.delete", id, "error", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"success": true})
		s.audit(user, namespace, "file.delete", id, "ok", "")
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *masterServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	active, dead, totalFiles, chunks, used, total := s.statusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"active_nodes": active,
		"dead_nodes":   dead,
		"total_files":  totalFiles,
		"total_chunks": chunks,
		"used_space":   used,
		"total_space":  total,
	})
}

func (s *masterServer) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	nodes := s.listNodes()
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *masterServer) handleNamespaces(w http.ResponseWriter, r *http.Request) {
	user, _ := s.userNamespaceFromRequest(r)
	if r.Method == http.MethodGet {
		if !isAdmin(user) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			return
		}
		state := s.fsm.State()
		out := make([]*metadata.Namespace, 0, len(state.Namespaces))
		for _, ns := range state.Namespaces {
			c := *ns
			out = append(out, &c)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		writeJSON(w, http.StatusOK, map[string]any{"namespaces": out})
		return
	}
	if r.Method == http.MethodPost {
		if !isAdmin(user) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
			return
		}
		var req namespaceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if req.Name == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name required"})
			return
		}
		if req.Owner == "" {
			req.Owner = user
		}
		ns := metadata.Namespace{
			Name:      req.Name,
			Owner:     req.Owner,
			Quota:     req.Quota,
			CreatedAt: time.Now().UTC(),
			ACL:       req.ACL,
		}
		if err := s.upsertNamespace(ns); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		s.audit(user, req.Name, "namespace.upsert", req.Name, "ok", "")
		writeJSON(w, http.StatusOK, map[string]any{"success": true})
		return
	}
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
}

func (s *masterServer) handleNamespaceByName(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/v1/namespaces/")
	if name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "namespace required"})
		return
	}
	user, _ := s.userNamespaceFromRequest(r)
	ns, ok := s.getNamespace(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if !hasPermission(ns, user, "read") {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden"})
		return
	}
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, http.StatusOK, ns)
}

// gRPC MasterService implementation

func (s *masterServer) UploadFile(ctx context.Context, req *pb.UploadRequest) (*pb.UploadResponse, error) {
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		s.audit(user, namespace, "upload.plan", req.GetFilename(), "denied", err.Error())
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !hasPermission(ns, user, "write") {
		s.audit(user, namespace, "upload.plan", req.GetFilename(), "denied", "forbidden")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err := s.checkQuota(namespace, req.GetFileSize()); err != nil {
		s.audit(user, namespace, "upload.plan", req.GetFilename(), "denied", err.Error())
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	}
	plan, err := s.planUpload(uploadPlanRequest{
		Filename:          req.GetFilename(),
		FileSize:          req.GetFileSize(),
		ChunkSize:         req.GetChunkSize(),
		ReplicationFactor: int(req.GetReplicationFactor()),
		UseErasureCoding:  req.GetUseErasureCoding(),
		DataShards:        4,
		ParityShards:      2,
		Metadata:          req.GetMetadata(),
	}, user, namespace)
	if err != nil {
		s.audit(user, namespace, "upload.plan", req.GetFilename(), "error", err.Error())
		return nil, status.Errorf(codes.FailedPrecondition, "upload plan: %v", err)
	}
	s.audit(user, namespace, "upload.plan", plan.FileID, "ok", "")
	allocs := make([]*pb.ChunkAllocation, 0, len(plan.ChunkAllocations))
	for _, a := range plan.ChunkAllocations {
		allocs = append(allocs, &pb.ChunkAllocation{
			ChunkId:         a.ChunkID,
			ChunkIndex:      int32(a.ChunkIndex),
			TargetNodes:     a.TargetNodes,
			TargetAddresses: a.TargetAddresses,
		})
	}
	return &pb.UploadResponse{
		FileId:           plan.FileID,
		ChunkAllocations: allocs,
	}, nil
}

func (s *masterServer) DownloadFile(ctx context.Context, req *pb.DownloadRequest) (*pb.DownloadResponse, error) {
	meta, err := s.getFile(req.GetFileId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !s.fileInNamespace(meta, namespace) || !hasPermission(ns, user, "read") {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	return &pb.DownloadResponse{File: modelToProtoFile(meta)}, nil
}

func (s *masterServer) DeleteFile(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		s.audit(user, namespace, "file.delete", req.GetFileId(), "denied", err.Error())
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !hasPermission(ns, user, "write") {
		s.audit(user, namespace, "file.delete", req.GetFileId(), "denied", "forbidden")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err := s.deleteFile(req.GetFileId(), namespace); err != nil {
		s.audit(user, namespace, "file.delete", req.GetFileId(), "error", err.Error())
		return nil, status.Errorf(codes.FailedPrecondition, "delete file: %v", err)
	}
	s.audit(user, namespace, "file.delete", req.GetFileId(), "ok", "")
	return &pb.DeleteResponse{Success: true}, nil
}

func (s *masterServer) ListFiles(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !hasPermission(ns, user, "read") {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	files := s.listFiles(namespace)
	out := make([]*pb.FileMetadata, 0, len(files))
	for _, f := range files {
		out = append(out, modelToProtoFile(f))
	}
	return &pb.ListResponse{Files: out}, nil
}

func (s *masterServer) GetFileInfo(ctx context.Context, req *pb.FileInfoRequest) (*pb.FileMetadata, error) {
	meta, err := s.getFile(req.GetFileId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !s.fileInNamespace(meta, namespace) || !hasPermission(ns, user, "read") {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	return modelToProtoFile(meta), nil
}

func (s *masterServer) AllocateChunks(ctx context.Context, req *pb.AllocateRequest) (*pb.AllocateResponse, error) {
	if req.GetChunks() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "chunks must be > 0")
	}
	state := s.fsm.State()
	file, ok := state.Files[req.GetFileId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "file not found")
	}
	user, namespace := s.userNamespaceFromContext(ctx)
	ns, err := s.getOrCreateNamespace(namespace)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !s.fileInNamespace(file, namespace) || !hasPermission(ns, user, "read") {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	allocs := make([]*pb.ChunkAllocation, 0, req.GetChunks())
	for i := 0; i < int(req.GetChunks()); i++ {
		chunkID := uuid.NewString()
		replicas := file.ReplicationFactor
		if replicas <= 0 {
			replicas = 3
		}
		nodes := s.ring.GetNodes(chunkID, replicas)
		addrs := make([]string, 0, len(nodes))
		for _, nodeID := range nodes {
			if n, ok := state.Nodes[nodeID]; ok {
				addrs = append(addrs, n.Address)
			}
		}
		allocs = append(allocs, &pb.ChunkAllocation{
			ChunkId:         chunkID,
			ChunkIndex:      int32(i),
			TargetNodes:     nodes,
			TargetAddresses: addrs,
		})
	}
	return &pb.AllocateResponse{ChunkAllocations: allocs}, nil
}

func (s *masterServer) ReportChunkCompletion(ctx context.Context, req *pb.ChunkCompletionRequest) (*pb.ChunkCompletionResponse, error) {
	state := s.fsm.State()
	file, ok := state.Files[req.GetFileId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "file not found")
	}
	updated := *file
	updated.Chunks = make([]model.ChunkInfo, len(file.Chunks))
	copy(updated.Chunks, file.Chunks)

	found := false
	for i := range updated.Chunks {
		if updated.Chunks[i].ChunkID == req.GetChunkId() {
			updated.Chunks[i].Checksum = req.GetChecksum()
			found = true
			break
		}
	}
	if !found {
		return nil, status.Error(codes.NotFound, "chunk not found")
	}
	updated.Version++
	updated.ModifiedAtUnix = time.Now().Unix()
	raw, _ := json.Marshal(updated)
	if _, _, ok := s.raft.Propose("create_file", raw); !ok {
		return nil, status.Error(codes.FailedPrecondition, "not leader")
	}
	return &pb.ChunkCompletionResponse{Success: true}, nil
}

func (s *masterServer) RegisterNode(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	node := model.NodeInfo{
		NodeID:            req.GetNodeId(),
		Address:           req.GetAddress(),
		NodeType:          req.GetNodeType(),
		Status:            "active",
		TotalSpace:        req.GetTotalSpace(),
		UsedSpace:         req.GetUsedSpace(),
		LastHeartbeatUnix: time.Now().Unix(),
	}
	if err := s.registerNode(node); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "register node: %v", err)
	}
	return &pb.RegisterResponse{Success: true, Message: "registered"}, nil
}

func (s *masterServer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if err := s.updateHeartbeat(req.GetNodeId(), req.GetTotalSpace(), req.GetUsedSpace(), req.GetChunkIds()); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "heartbeat: %v", err)
	}
	return &pb.HeartbeatResponse{Success: true}, nil
}

func (s *masterServer) ListNodes(ctx context.Context, req *pb.ListNodesRequest) (*pb.ListNodesResponse, error) {
	nodes := s.listNodes()
	out := make([]*pb.NodeInfo, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, modelToProtoNode(n))
	}
	return &pb.ListNodesResponse{Nodes: out}, nil
}

func (s *masterServer) TriggerReplication(ctx context.Context, req *pb.ReplicationRequest) (*pb.ReplicationResponse, error) {
	err := s.replicateChunk(req.GetChunkId())
	if err != nil {
		s.setReplicationStatus(req.GetChunkId(), "failed: "+err.Error())
		return &pb.ReplicationResponse{Accepted: false}, nil
	}
	s.setReplicationStatus(req.GetChunkId(), "ok")
	return &pb.ReplicationResponse{Accepted: true}, nil
}

func (s *masterServer) GetReplicationStatus(ctx context.Context, req *pb.ReplicationStatusRequest) (*pb.ReplicationStatusResponse, error) {
	s.mu.RLock()
	statusValue := s.replicationStatus[req.GetChunkId()]
	s.mu.RUnlock()
	if statusValue == "" {
		statusValue = "unknown"
	}
	return &pb.ReplicationStatusResponse{Status: statusValue}, nil
}

func (s *masterServer) GetClusterStatus(ctx context.Context, req *pb.ClusterStatusRequest) (*pb.ClusterStatusResponse, error) {
	active, dead, totalFiles, totalChunks, used, total := s.statusSnapshot()
	return &pb.ClusterStatusResponse{
		ActiveNodes: int32(active),
		DeadNodes:   int32(dead),
		TotalFiles:  int64(totalFiles),
		TotalChunks: int64(totalChunks),
		UsedSpace:   used,
		TotalSpace:  total,
	}, nil
}

func (s *masterServer) RebalanceCluster(ctx context.Context, req *pb.RebalanceRequest) (*pb.RebalanceResponse, error) {
	// Ring already balances future allocations; full historical rebalance is pending.
	return &pb.RebalanceResponse{Started: true}, nil
}

func (s *masterServer) GarbageCollect(ctx context.Context, req *pb.GCRequest) (*pb.GCResponse, error) {
	go s.gcOnce()
	return &pb.GCResponse{Started: true}, nil
}

type rebalanceResult struct {
	Moved  int
	Errors int
}

func (s *masterServer) rebalanceLoop() {
	if s.rebalanceInterval <= 0 {
		return
	}
	ticker := time.NewTicker(s.rebalanceInterval)
	defer ticker.Stop()
	for range ticker.C {
		s.rebalanceOnce()
	}
}

func (s *masterServer) gcLoop() {
	if s.gcInterval <= 0 {
		return
	}
	ticker := time.NewTicker(s.gcInterval)
	defer ticker.Stop()
	for range ticker.C {
		s.gcOnce()
	}
}

func (s *masterServer) rebalanceOnce() rebalanceResult {
	state := s.fsm.State()
	nodes := make([]*model.NodeInfo, 0)
	for _, node := range state.Nodes {
		if node.NodeType != "worker" || node.Status == "dead" || node.TotalSpace == 0 {
			continue
		}
		c := *node
		nodes = append(nodes, &c)
	}
	if len(nodes) < 2 {
		return rebalanceResult{}
	}

	type nodeLoad struct {
		node  *model.NodeInfo
		ratio float64
	}
	loads := make([]nodeLoad, 0, len(nodes))
	for _, n := range nodes {
		loads = append(loads, nodeLoad{
			node:  n,
			ratio: float64(n.UsedSpace) / float64(n.TotalSpace),
		})
	}
	sort.Slice(loads, func(i, j int) bool { return loads[i].ratio > loads[j].ratio })

	chunkMap := make(map[string]struct {
		fileID string
		file   *model.FileMetadata
		idx    int
	})
	for fileID, file := range state.Files {
		for i := range file.Chunks {
			ch := file.Chunks[i]
			copyFile := *file
			copyFile.Chunks = make([]model.ChunkInfo, len(file.Chunks))
			copy(copyFile.Chunks, file.Chunks)
			chunkMap[ch.ChunkID] = struct {
				fileID string
				file   *model.FileMetadata
				idx    int
			}{fileID: fileID, file: &copyFile, idx: i}
		}
	}

	result := rebalanceResult{}
	if s.rebalanceMaxMoves <= 0 {
		return result
	}

	lowIdx := len(loads) - 1
	for result.Moved < s.rebalanceMaxMoves {
		high := loads[0]
		low := loads[lowIdx]
		if high.ratio-low.ratio < s.rebalanceThreshold {
			break
		}
		if len(high.node.Chunks) == 0 {
			break
		}

		moved := false
		for _, chunkID := range high.node.Chunks {
			meta, ok := chunkMap[chunkID]
			if !ok {
				continue
			}
			ch := meta.file.Chunks[meta.idx]
			if ch.IsErasureCoded {
				continue
			}
			if hasReplicaOn(ch.Replicas, low.node.NodeID) {
				continue
			}
			srcAddr := replicaAddress(ch.Replicas, high.node.NodeID)
			if srcAddr == "" {
				continue
			}
			if err := replicateChunkAcrossWorkers(srcAddr, low.node.Address, chunkID, meta.fileID, int32(ch.ChunkIndex)); err != nil {
				result.Errors++
				continue
			}
			if err := deleteChunkOnWorker(srcAddr, chunkID); err != nil {
				result.Errors++
			}
			ch.Replicas = removeReplica(ch.Replicas, high.node.NodeID)
			ch.Replicas = append(ch.Replicas, model.ReplicaLocation{
				NodeID:       low.node.NodeID,
				Address:      low.node.Address,
				LastVerified: time.Now().Unix(),
			})
			meta.file.Chunks[meta.idx] = ch
			_ = s.persistFileUpdate(meta.file)

			high.node.Chunks = removeString(high.node.Chunks, chunkID)
			low.node.Chunks = append(low.node.Chunks, chunkID)
			_ = s.updateNodeChunks(high.node)
			_ = s.updateNodeChunks(low.node)

			chunkSize := ch.Size
			high.node.UsedSpace = maxInt64(0, high.node.UsedSpace-chunkSize)
			low.node.UsedSpace += chunkSize
			high.ratio = float64(high.node.UsedSpace) / float64(high.node.TotalSpace)
			low.ratio = float64(low.node.UsedSpace) / float64(low.node.TotalSpace)

			result.Moved++
			moved = true
			break
		}
		if !moved {
			break
		}
		sort.Slice(loads, func(i, j int) bool { return loads[i].ratio > loads[j].ratio })
		lowIdx = len(loads) - 1
	}
	if result.Moved > 0 {
		log.Printf("rebalance moved %d chunks (errors=%d)", result.Moved, result.Errors)
	}
	return result
}

func (s *masterServer) gcOnce() {
	state := s.fsm.State()
	referenced := make(map[string]struct{})
	for _, file := range state.Files {
		for _, ch := range file.Chunks {
			if ch.IsErasureCoded {
				total := ch.ErasureDataShards + ch.ErasureParityShards
				if total <= 0 {
					total = 1
				}
				for i := 0; i < total; i++ {
					referenced[shardKey(ch.ChunkID, i)] = struct{}{}
				}
				continue
			}
			referenced[ch.ChunkID] = struct{}{}
		}
	}

	deleted := 0
	for _, node := range state.Nodes {
		if node.NodeType != "worker" || node.Status == "dead" {
			continue
		}
		c := *node
		changed := false
		nextChunks := make([]string, 0, len(c.Chunks))
		for _, chunkID := range c.Chunks {
			if _, ok := referenced[chunkID]; ok {
				nextChunks = append(nextChunks, chunkID)
				continue
			}
			if err := deleteChunkOnWorker(c.Address, chunkID); err != nil {
				nextChunks = append(nextChunks, chunkID)
				continue
			}
			deleted++
			changed = true
		}
		if changed {
			c.Chunks = nextChunks
			_ = s.updateNodeChunks(&c)
		}
	}
	if deleted > 0 {
		log.Printf("gc removed %d orphaned chunks", deleted)
	}
}

func (s *masterServer) updateNodeChunks(node *model.NodeInfo) error {
	node.LastHeartbeatUnix = time.Now().Unix()
	raw, _ := json.Marshal(node)
	if _, _, ok := s.raft.Propose("update_node", raw); !ok {
		return fmt.Errorf("not leader")
	}
	return nil
}

func hasReplicaOn(replicas []model.ReplicaLocation, nodeID string) bool {
	for _, r := range replicas {
		if r.NodeID == nodeID {
			return true
		}
	}
	return false
}

func replicaAddress(replicas []model.ReplicaLocation, nodeID string) string {
	for _, r := range replicas {
		if r.NodeID == nodeID {
			return r.Address
		}
	}
	return ""
}

func removeReplica(replicas []model.ReplicaLocation, nodeID string) []model.ReplicaLocation {
	out := make([]model.ReplicaLocation, 0, len(replicas))
	for _, r := range replicas {
		if r.NodeID == nodeID {
			continue
		}
		out = append(out, r)
	}
	return out
}

func removeString(list []string, value string) []string {
	out := make([]string, 0, len(list))
	for _, v := range list {
		if v == value {
			continue
		}
		out = append(out, v)
	}
	return out
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *masterServer) planUpload(req uploadPlanRequest, user, namespace string) (*uploadPlanResponse, error) {
	if req.Filename == "" || req.FileSize < 0 {
		return nil, fmt.Errorf("invalid filename or size")
	}
	if req.ChunkSize <= 0 {
		req.ChunkSize = 64 * 1024 * 1024
	}
	if req.ReplicationFactor <= 0 {
		req.ReplicationFactor = 3
	}
	if req.DataShards <= 0 {
		req.DataShards = 4
	}
	if req.ParityShards <= 0 {
		req.ParityShards = 2
	}

	fileID := uuid.NewString()
	chunkCount := int((req.FileSize + req.ChunkSize - 1) / req.ChunkSize)
	if chunkCount == 0 {
		chunkCount = 1
	}
	allocs := make([]chunkAllocation, 0, chunkCount)
	chunks := make([]model.ChunkInfo, 0, chunkCount)
	state := s.fsm.State()

	for i := 0; i < chunkCount; i++ {
		chunkID := uuid.NewString()
		targets := req.ReplicationFactor
		if req.UseErasureCoding {
			targets = req.DataShards + req.ParityShards
		}
		nodes := s.ring.GetNodes(chunkID, targets)
		addrs := make([]string, 0, len(nodes))
		replicas := make([]model.ReplicaLocation, 0, len(nodes))
		for idx, nodeID := range nodes {
			n, ok := state.Nodes[nodeID]
			if !ok || n.Status == "dead" {
				continue
			}
			addr := n.Address
			if req.UseErasureCoding {
				addr = encodeShardAddress(addr, idx)
			}
			addrs = append(addrs, addr)
			replicas = append(replicas, model.ReplicaLocation{
				NodeID:       nodeID,
				Address:      addr,
				LastVerified: time.Now().Unix(),
			})
		}
		if req.UseErasureCoding && len(addrs) < targets {
			return nil, fmt.Errorf("insufficient nodes for erasure coding: need %d, have %d", targets, len(addrs))
		}
		chunkSize := req.ChunkSize
		if i == chunkCount-1 {
			remaining := req.FileSize - int64(i)*req.ChunkSize
			if remaining > 0 {
				chunkSize = remaining
			}
		}
		chunks = append(chunks, model.ChunkInfo{
			ChunkID:             chunkID,
			ChunkIndex:          i,
			Size:                chunkSize,
			Replicas:            replicas,
			IsErasureCoded:      req.UseErasureCoding,
			ErasureDataShards:   req.DataShards,
			ErasureParityShards: req.ParityShards,
		})
		allocs = append(allocs, chunkAllocation{
			ChunkID:         chunkID,
			ChunkIndex:      i,
			TargetNodes:     nodes,
			TargetAddresses: addrs,
		})
	}

	now := time.Now().Unix()
	if req.Metadata == nil {
		req.Metadata = make(map[string]string)
	}
	req.Metadata["namespace"] = namespace
	meta := model.FileMetadata{
		FileID:              fileID,
		Name:                req.Filename,
		Size:                req.FileSize,
		ChunkSize:           req.ChunkSize,
		Chunks:              chunks,
		CreatedAtUnix:       now,
		ModifiedAtUnix:      now,
		Version:             1,
		Owner:               user,
		Metadata:            req.Metadata,
		ReplicationFactor:   req.ReplicationFactor,
		UseErasureCoding:    req.UseErasureCoding,
		ErasureDataShards:   req.DataShards,
		ErasureParityShards: req.ParityShards,
	}
	raw, _ := json.Marshal(meta)
	if _, _, ok := s.raft.Propose("create_file", raw); !ok {
		return nil, fmt.Errorf("not leader")
	}
	if err := s.adjustNamespaceUsage(namespace, req.FileSize); err != nil {
		return nil, err
	}

	return &uploadPlanResponse{
		FileID:           fileID,
		ChunkAllocations: allocs,
	}, nil
}

func (s *masterServer) registerNode(node model.NodeInfo) error {
	if node.NodeID == "" || node.Address == "" {
		return fmt.Errorf("node id/address required")
	}
	if node.NodeType == "" {
		node.NodeType = "worker"
	}
	node.Status = "active"
	node.LastHeartbeatUnix = time.Now().Unix()
	raw, _ := json.Marshal(node)
	if _, _, ok := s.raft.Propose("register_node", raw); !ok {
		return fmt.Errorf("not leader")
	}
	s.ring.AddNode(node.NodeID)
	return nil
}

func (s *masterServer) updateHeartbeat(nodeID string, totalSpace, usedSpace int64, chunkIDs []string) error {
	state := s.fsm.State()
	node, ok := state.Nodes[nodeID]
	if !ok {
		return fmt.Errorf("node not registered")
	}
	node.UsedSpace = usedSpace
	node.TotalSpace = totalSpace
	node.LastHeartbeatUnix = time.Now().Unix()
	node.Status = "active"
	node.Chunks = chunkIDs
	raw, _ := json.Marshal(node)
	if _, _, ok := s.raft.Propose("update_node", raw); !ok {
		return fmt.Errorf("not leader")
	}
	s.ring.AddNode(nodeID)
	return nil
}

func (s *masterServer) deleteFile(fileID string, namespace string) error {
	if fileID == "" {
		return fmt.Errorf("file id required")
	}
	file, err := s.getFile(fileID)
	if err != nil {
		return err
	}
	if !s.fileInNamespace(file, namespace) {
		return fmt.Errorf("forbidden")
	}
	raw, _ := json.Marshal(map[string]string{"file_id": fileID})
	if _, _, ok := s.raft.Propose("delete_file", raw); !ok {
		return fmt.Errorf("not leader")
	}
	_ = s.adjustNamespaceUsage(namespace, -file.Size)
	return nil
}

func (s *masterServer) getFile(fileID string) (*model.FileMetadata, error) {
	state := s.fsm.State()
	f, ok := state.Files[fileID]
	if !ok {
		return nil, fmt.Errorf("file not found")
	}
	c := *f
	return &c, nil
}

func (s *masterServer) listFiles(namespace string) []*model.FileMetadata {
	state := s.fsm.State()
	out := make([]*model.FileMetadata, 0, len(state.Files))
	for _, f := range state.Files {
		if !s.fileInNamespace(f, namespace) {
			continue
		}
		c := *f
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *masterServer) listNodes() []*model.NodeInfo {
	state := s.fsm.State()
	out := make([]*model.NodeInfo, 0, len(state.Nodes))
	for _, n := range state.Nodes {
		c := *n
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

func (s *masterServer) statusSnapshot() (active int, dead int, totalFiles int, totalChunks int, used int64, total int64) {
	state := s.fsm.State()
	for _, node := range state.Nodes {
		if node.Status == "dead" {
			dead++
		} else {
			active++
		}
		used += node.UsedSpace
		total += node.TotalSpace
	}
	for _, file := range state.Files {
		totalChunks += len(file.Chunks)
	}
	return active, dead, len(state.Files), totalChunks, used, total
}

func (s *masterServer) nodeHealthLoop() {
	ticker := time.NewTicker(nodeHealthCheckInterval)
	defer ticker.Stop()
	for range ticker.C {
		s.markStaleNodesDead()
	}
}

func (s *masterServer) metricsLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		s.updateMetrics()
	}
}

func (s *masterServer) updateMetrics() {
	active, dead, totalFiles, chunks, used, total := s.statusSnapshot()
	masterActiveNodes.Set(float64(active))
	masterDeadNodes.Set(float64(dead))
	masterFilesTotal.Set(float64(totalFiles))
	masterChunksTotal.Set(float64(chunks))
	masterStorageUsed.Set(float64(used))
	masterStorageTotal.Set(float64(total))
}

func (s *masterServer) markStaleNodesDead() {
	state := s.fsm.State()
	now := time.Now().Unix()

	for _, node := range state.Nodes {
		if node.NodeType != "worker" {
			continue
		}
		age := time.Duration(now-node.LastHeartbeatUnix) * time.Second
		if age <= nodeHeartbeatTimeout || node.Status == "dead" {
			continue
		}

		node.Status = "dead"
		raw, _ := json.Marshal(node)
		if _, _, ok := s.raft.Propose("update_node", raw); !ok {
			continue
		}
		s.ring.RemoveNode(node.NodeID)
		go s.handleNodeFailure(node.NodeID, append([]string(nil), node.Chunks...))
		log.Printf("node marked dead: %s (heartbeat age: %s)", node.NodeID, age)
	}
}

func (s *masterServer) handleNodeFailure(nodeID string, chunkIDs []string) {
	seen := make(map[string]struct{})
	for _, chunkID := range chunkIDs {
		if chunkID == "" {
			continue
		}
		base := baseChunkIDFromShard(chunkID)
		if _, ok := seen[base]; ok {
			continue
		}
		seen[base] = struct{}{}
		if err := s.replicateChunk(base); err != nil {
			s.setReplicationStatus(base, "failed: "+err.Error())
			log.Printf("re-replication failed for chunk %s (node %s): %v", base, nodeID, err)
			continue
		}
		s.setReplicationStatus(base, "ok")
	}
}

func (s *masterServer) replicateChunk(chunkID string) error {
	if chunkID == "" {
		return fmt.Errorf("chunk id required")
	}
	state := s.fsm.State()

	var (
		targetFile   *model.FileMetadata
		targetFileID string
		chunkIndex   int
	)
	for fileID, file := range state.Files {
		for i := range file.Chunks {
			if file.Chunks[i].ChunkID == chunkID {
				copyFile := *file
				copyFile.Chunks = make([]model.ChunkInfo, len(file.Chunks))
				copy(copyFile.Chunks, file.Chunks)
				targetFile = &copyFile
				targetFileID = fileID
				chunkIndex = i
				break
			}
		}
		if targetFile != nil {
			break
		}
	}
	if targetFile == nil {
		return fmt.Errorf("chunk not found in metadata")
	}

	ch := targetFile.Chunks[chunkIndex]
	if ch.IsErasureCoded {
		return s.replicateErasureChunk(targetFileID, targetFile, chunkIndex, state)
	}
	liveReplicas := make([]model.ReplicaLocation, 0, len(ch.Replicas))
	existingNodes := make(map[string]struct{}, len(ch.Replicas))
	for _, replica := range ch.Replicas {
		node, ok := state.Nodes[replica.NodeID]
		if !ok || node.Status == "dead" {
			continue
		}
		liveReplicas = append(liveReplicas, replica)
		existingNodes[replica.NodeID] = struct{}{}
	}
	if len(liveReplicas) == 0 {
		return fmt.Errorf("no live replicas available")
	}

	desired := targetFile.ReplicationFactor
	if desired <= 0 {
		desired = 3
	}
	if ch.IsErasureCoded {
		desired = ch.ErasureDataShards + ch.ErasureParityShards
	}
	if desired < 1 {
		desired = 1
	}

	need := desired - len(liveReplicas)
	if need <= 0 {
		// Metadata cleanup only.
		ch.Replicas = liveReplicas
		targetFile.Chunks[chunkIndex] = ch
		return s.persistFileUpdate(targetFile)
	}

	candidates := s.ring.GetNodes(chunkID, s.ring.NodeCount())
	for _, nodeID := range candidates {
		if need <= 0 {
			break
		}
		if _, exists := existingNodes[nodeID]; exists {
			continue
		}
		node, ok := state.Nodes[nodeID]
		if !ok || node.Status == "dead" {
			continue
		}
		source := liveReplicas[0]
		if err := replicateChunkAcrossWorkers(source.Address, node.Address, chunkID, targetFileID, int32(ch.ChunkIndex)); err != nil {
			continue
		}
		liveReplicas = append(liveReplicas, model.ReplicaLocation{
			NodeID:       node.NodeID,
			Address:      node.Address,
			LastVerified: time.Now().Unix(),
		})
		existingNodes[nodeID] = struct{}{}
		need--
	}

	ch.Replicas = liveReplicas
	targetFile.Chunks[chunkIndex] = ch
	if err := s.persistFileUpdate(targetFile); err != nil {
		return err
	}
	if need > 0 {
		return fmt.Errorf("insufficient healthy nodes for full replication")
	}
	return nil
}

func (s *masterServer) persistFileUpdate(file *model.FileMetadata) error {
	file.ModifiedAtUnix = time.Now().Unix()
	file.Version++
	raw, _ := json.Marshal(file)
	if _, _, ok := s.raft.Propose("create_file", raw); !ok {
		return fmt.Errorf("not leader")
	}
	return nil
}

func replicateChunkAcrossWorkers(sourceAddr, targetAddr, chunkID, fileID string, chunkIndex int32) error {
	srcRPC := normalizeRPCAddress(sourceAddr)
	dstRPC := normalizeRPCAddress(targetAddr)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	conn, err := grpc.NewClient(srcRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		defer conn.Close()
		client := pb.NewWorkerServiceClient(conn)
		resp, err := client.ReplicateChunk(ctx, &pb.ReplicateChunkRequest{
			ChunkId:       chunkID,
			FileId:        fileID,
			ChunkIndex:    chunkIndex,
			TargetAddress: dstRPC,
		})
		if err == nil && resp.GetSuccess() {
			return nil
		}
	}

	// HTTP fallback for older worker deployments using URL addresses.
	srcURL := normalizeHTTPAddress(sourceAddr)
	dstURL := normalizeHTTPAddress(targetAddr)
	if srcURL == "" || dstURL == "" {
		return fmt.Errorf("replication failed via grpc and no http fallback")
	}
	httpClient := &http.Client{Timeout: rpcTimeout}
	resp, err := httpClient.Get(strings.TrimRight(srcURL, "/") + "/v1/chunks/" + chunkID)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("source http get status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	putReq, _ := http.NewRequest(http.MethodPut, strings.TrimRight(dstURL, "/")+"/v1/chunks/"+chunkID, bytes.NewReader(body))
	putResp, err := httpClient.Do(putReq)
	if err != nil {
		return err
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode >= 300 {
		return fmt.Errorf("target http put status %d", putResp.StatusCode)
	}
	return nil
}

func deleteChunkOnWorker(addr, chunkID string) error {
	target := normalizeRPCAddress(addr)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		defer conn.Close()
		client := pb.NewWorkerServiceClient(conn)
		resp, err := client.DeleteChunk(ctx, &pb.DeleteChunkRequest{ChunkId: chunkID})
		if err == nil && resp.GetSuccess() {
			return nil
		}
	}

	httpAddr := normalizeHTTPAddress(addr)
	if httpAddr == "" {
		return fmt.Errorf("delete chunk failed via grpc and no http fallback")
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, strings.TrimRight(httpAddr, "/")+"/v1/chunks/"+chunkID, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("delete chunk http status %d", resp.StatusCode)
	}
	return nil
}

func (s *masterServer) replicateErasureChunk(fileID string, file *model.FileMetadata, chunkIndex int, state *metadata.FSState) error {
	if file == nil || chunkIndex < 0 || chunkIndex >= len(file.Chunks) {
		return fmt.Errorf("invalid erasure chunk")
	}
	ch := file.Chunks[chunkIndex]
	dataShards := ch.ErasureDataShards
	parityShards := ch.ErasureParityShards
	if dataShards <= 0 {
		dataShards = 4
	}
	if parityShards <= 0 {
		parityShards = 2
	}
	total := dataShards + parityShards

	liveReplicas := make([]model.ReplicaLocation, 0, len(ch.Replicas))
	shardToReplica := make(map[int]model.ReplicaLocation)
	for _, replica := range ch.Replicas {
		node, ok := state.Nodes[replica.NodeID]
		if !ok || node.Status == "dead" {
			continue
		}
		_, shardIdx := decodeShardAddress(replica.Address)
		if shardIdx >= 0 && shardIdx < total {
			shardToReplica[shardIdx] = replica
		}
		liveReplicas = append(liveReplicas, replica)
	}

	missing := make([]int, 0)
	for i := 0; i < total; i++ {
		if _, ok := shardToReplica[i]; !ok {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 {
		return nil
	}

	shards := make([][]byte, total)
	available := 0
	for idx, replica := range shardToReplica {
		data, err := fetchChunkFromWorker(replica.Address, shardKey(ch.ChunkID, idx))
		if err != nil {
			continue
		}
		shards[idx] = data
		available++
		if available >= dataShards {
			break
		}
	}
	if available < dataShards {
		return fmt.Errorf("not enough shards to reconstruct: %d/%d", available, dataShards)
	}

	enc, err := erasure.NewEncoder(dataShards, parityShards)
	if err != nil {
		return err
	}
	decoded, err := enc.Decode(shards, int(ch.Size))
	if err != nil {
		return err
	}
	allShards, _, err := enc.Encode(decoded)
	if err != nil {
		return err
	}

	candidates := s.ring.GetNodes(ch.ChunkID, s.ring.NodeCount())
	usedNodes := make(map[string]struct{})
	for _, replica := range liveReplicas {
		usedNodes[replica.NodeID] = struct{}{}
	}

	for _, shardIdx := range missing {
		if shardIdx < 0 || shardIdx >= len(allShards) {
			continue
		}
		var targetNode *model.NodeInfo
		for _, nodeID := range candidates {
			if _, used := usedNodes[nodeID]; used {
				continue
			}
			node, ok := state.Nodes[nodeID]
			if !ok || node.Status == "dead" {
				continue
			}
			targetNode = node
			break
		}
		if targetNode == nil {
			return fmt.Errorf("no target node for shard %d", shardIdx)
		}
		shardID := shardKey(ch.ChunkID, shardIdx)
		if err := uploadChunkToWorker(targetNode.Address, shardID, fileID, int32(ch.ChunkIndex), allShards[shardIdx]); err != nil {
			return err
		}
		usedNodes[targetNode.NodeID] = struct{}{}
		liveReplicas = append(liveReplicas, model.ReplicaLocation{
			NodeID:       targetNode.NodeID,
			Address:      encodeShardAddress(targetNode.Address, shardIdx),
			LastVerified: time.Now().Unix(),
		})
	}

	ch.Replicas = liveReplicas
	file.Chunks[chunkIndex] = ch
	return s.persistFileUpdate(file)
}

func fetchChunkFromWorker(addr, chunkID string) ([]byte, error) {
	target := normalizeRPCAddress(addr)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		defer conn.Close()
		client := pb.NewWorkerServiceClient(conn)
		stream, err := client.GetChunk(ctx, &pb.GetChunkRequest{ChunkId: chunkID})
		if err == nil {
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
	}

	httpAddr := normalizeHTTPAddress(addr)
	if httpAddr == "" {
		return nil, fmt.Errorf("chunk fetch failed via grpc and no http fallback")
	}
	resp, err := http.Get(strings.TrimRight(httpAddr, "/") + "/v1/chunks/" + chunkID)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("chunk fetch http status %d", resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func uploadChunkToWorker(addr, chunkID, fileID string, chunkIndex int32, data []byte) error {
	target := normalizeRPCAddress(addr)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err == nil {
		defer conn.Close()
		client := pb.NewWorkerServiceClient(conn)
		stream, err := client.StoreChunk(ctx)
		if err == nil {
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
			if _, err := stream.CloseAndRecv(); err == nil {
				return nil
			}
		}
	}

	httpAddr := normalizeHTTPAddress(addr)
	if httpAddr == "" {
		return fmt.Errorf("chunk upload failed via grpc and no http fallback")
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, strings.TrimRight(httpAddr, "/")+"/v1/chunks/"+chunkID, bytes.NewReader(data))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("chunk upload http status %d", resp.StatusCode)
	}
	return nil
}

func baseChunkIDFromShard(chunkID string) string {
	if idx := strings.LastIndex(chunkID, "-shard-"); idx > 0 {
		return chunkID[:idx]
	}
	return chunkID
}

func shardKey(chunkID string, shard int) string {
	return fmt.Sprintf("%s-shard-%d", chunkID, shard)
}

func encodeShardAddress(addr string, shard int) string {
	if shard < 0 {
		return addr
	}
	return fmt.Sprintf("%s|shard=%d", addr, shard)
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

func normalizeRPCAddress(addr string) string {
	addr, _ = decodeShardAddress(addr)
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err == nil && u.Host != "" {
			return u.Host
		}
		return strings.TrimPrefix(strings.TrimPrefix(addr, "http://"), "https://")
	}
	return addr
}

func normalizeHTTPAddress(addr string) string {
	if addr == "" {
		return ""
	}
	addr, _ = decodeShardAddress(addr)
	if strings.Contains(addr, "://") {
		return addr
	}
	return "http://" + addr
}

func parseRaftPeers(peers string, selfID string) (map[string]string, []string, error) {
	if peers == "" {
		return map[string]string{}, nil, nil
	}
	out := make(map[string]string)
	ids := make([]string, 0)
	for _, part := range strings.Split(peers, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segments := strings.SplitN(part, "=", 2)
		if len(segments) != 2 {
			return nil, nil, fmt.Errorf("invalid raft peer: %s", part)
		}
		id := strings.TrimSpace(segments[0])
		addr := strings.TrimSpace(segments[1])
		if id == "" || addr == "" {
			return nil, nil, fmt.Errorf("invalid raft peer: %s", part)
		}
		out[id] = addr
		if id != selfID {
			ids = append(ids, id)
		}
	}
	return out, ids, nil
}

func (s *masterServer) setReplicationStatus(chunkID, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replicationStatus[chunkID] = value
}

func modelToProtoFile(in *model.FileMetadata) *pb.FileMetadata {
	if in == nil {
		return nil
	}
	chunks := make([]*pb.ChunkInfo, 0, len(in.Chunks))
	for _, c := range in.Chunks {
		replicas := make([]*pb.ReplicaLocation, 0, len(c.Replicas))
		for _, r := range c.Replicas {
			replicas = append(replicas, &pb.ReplicaLocation{
				NodeId:           r.NodeID,
				Address:          r.Address,
				LastVerifiedUnix: r.LastVerified,
			})
		}
		chunks = append(chunks, &pb.ChunkInfo{
			ChunkId:             c.ChunkID,
			ChunkIndex:          int32(c.ChunkIndex),
			Size:                c.Size,
			Checksum:            c.Checksum,
			Replicas:            replicas,
			IsErasureCoded:      c.IsErasureCoded,
			ErasureDataShards:   int32(c.ErasureDataShards),
			ErasureParityShards: int32(c.ErasureParityShards),
		})
	}
	return &pb.FileMetadata{
		FileId:               in.FileID,
		Name:                 in.Name,
		Path:                 in.Path,
		Size:                 in.Size,
		ChunkSize:            in.ChunkSize,
		Chunks:               chunks,
		CreatedAtUnix:        in.CreatedAtUnix,
		ModifiedAtUnix:       in.ModifiedAtUnix,
		Version:              int32(in.Version),
		Owner:                in.Owner,
		Tags:                 in.Tags,
		Metadata:             in.Metadata,
		IsDeduplicated:       in.IsDeduplicated,
		IsCompressed:         in.IsCompressed,
		IsEncrypted:          in.IsEncrypted,
		CompressionAlgorithm: in.CompressionAlgorithm,
	}
}

func modelToProtoNode(in *model.NodeInfo) *pb.NodeInfo {
	if in == nil {
		return nil
	}
	return &pb.NodeInfo{
		NodeId:            in.NodeID,
		Address:           in.Address,
		NodeType:          in.NodeType,
		Status:            in.Status,
		TotalSpace:        in.TotalSpace,
		UsedSpace:         in.UsedSpace,
		LastHeartbeatUnix: in.LastHeartbeatUnix,
		Labels:            in.Labels,
		Chunks:            in.Chunks,
		CpuUsage:          in.CPUUsage,
		MemoryUsage:       in.MemoryUsage,
		NetworkBandwidth:  in.NetworkBandwidthBps,
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start))
	})
}

func (s *masterServer) userNamespaceFromRequest(r *http.Request) (string, string) {
	user := strings.TrimSpace(r.Header.Get("X-User"))
	if user == "" {
		user = "admin"
	}
	namespace := strings.TrimSpace(r.Header.Get("X-Namespace"))
	if namespace == "" {
		namespace = s.defaultNamespace
	}
	return user, namespace
}

func (s *masterServer) userNamespaceFromContext(ctx context.Context) (string, string) {
	user := "admin"
	namespace := s.defaultNamespace
	if md, ok := grpcmetadata.FromIncomingContext(ctx); ok {
		if v := md.Get("x-user"); len(v) > 0 && v[0] != "" {
			user = v[0]
		}
		if v := md.Get("x-namespace"); len(v) > 0 && v[0] != "" {
			namespace = v[0]
		}
	}
	return user, namespace
}

func (s *masterServer) ensureDefaultNamespace() {
	if s.defaultNamespace == "" {
		s.defaultNamespace = "default"
	}
	if _, ok := s.getNamespace(s.defaultNamespace); ok {
		return
	}
	ns := metadata.Namespace{
		Name:      s.defaultNamespace,
		Owner:     "admin",
		Quota:     s.defaultQuota,
		CreatedAt: time.Now().UTC(),
		ACL: []metadata.ACLEntry{
			{Principal: "admin", Permission: "admin"},
		},
	}
	_ = s.upsertNamespace(ns)
}

func (s *masterServer) reconcileNamespaceUsage() {
	state := s.fsm.State()
	usage := make(map[string]int64)
	for _, file := range state.Files {
		ns := s.defaultNamespace
		if file.Metadata != nil {
			if v, ok := file.Metadata["namespace"]; ok && v != "" {
				ns = v
			}
		}
		usage[ns] += file.Size
	}
	for name, ns := range state.Namespaces {
		target := usage[name]
		if ns.Used == target {
			continue
		}
		copyNS := *ns
		copyNS.Used = target
		_ = s.upsertNamespace(copyNS)
	}
}

func (s *masterServer) getNamespace(name string) (*metadata.Namespace, bool) {
	state := s.fsm.State()
	ns, ok := state.Namespaces[name]
	if !ok {
		return nil, false
	}
	c := *ns
	return &c, true
}

func (s *masterServer) getOrCreateNamespace(name string) (*metadata.Namespace, error) {
	if name == "" {
		name = s.defaultNamespace
	}
	ns, ok := s.getNamespace(name)
	if ok {
		return ns, nil
	}
	if name != s.defaultNamespace {
		return nil, fmt.Errorf("namespace not found")
	}
	newNS := metadata.Namespace{
		Name:      name,
		Owner:     "admin",
		Quota:     s.defaultQuota,
		CreatedAt: time.Now().UTC(),
		ACL: []metadata.ACLEntry{
			{Principal: "admin", Permission: "admin"},
		},
	}
	if err := s.upsertNamespace(newNS); err != nil {
		return nil, err
	}
	return &newNS, nil
}

func (s *masterServer) upsertNamespace(ns metadata.Namespace) error {
	raw, _ := json.Marshal(ns)
	if _, _, ok := s.raft.Propose("upsert_namespace", raw); !ok {
		return fmt.Errorf("not leader")
	}
	return nil
}

func (s *masterServer) adjustNamespaceUsage(name string, delta int64) error {
	ns, ok := s.getNamespace(name)
	if !ok {
		return fmt.Errorf("namespace not found")
	}
	ns.Used += delta
	if ns.Used < 0 {
		ns.Used = 0
	}
	return s.upsertNamespace(*ns)
}

func (s *masterServer) checkQuota(name string, size int64) error {
	ns, ok := s.getNamespace(name)
	if !ok {
		return fmt.Errorf("namespace not found")
	}
	if ns.Quota == 0 {
		return nil
	}
	if ns.Used+size > ns.Quota {
		return fmt.Errorf("quota exceeded")
	}
	return nil
}

func (s *masterServer) fileInNamespace(file *model.FileMetadata, namespace string) bool {
	if file == nil {
		return false
	}
	if namespace == "" {
		namespace = s.defaultNamespace
	}
	if file.Metadata != nil {
		if ns, ok := file.Metadata["namespace"]; ok && ns != "" {
			return ns == namespace
		}
	}
	return namespace == s.defaultNamespace
}

func isAdmin(user string) bool {
	return user == "admin"
}

func hasPermission(ns *metadata.Namespace, user, perm string) bool {
	if ns == nil {
		return false
	}
	if user == ns.Owner || isAdmin(user) {
		return true
	}
	for _, entry := range ns.ACL {
		if entry.Principal != user {
			continue
		}
		switch entry.Permission {
		case "admin":
			return true
		case "write":
			if perm == "write" || perm == "read" {
				return true
			}
		case "read":
			if perm == "read" {
				return true
			}
		}
	}
	return false
}

type auditEntry struct {
	Timestamp string `json:"ts"`
	User      string `json:"user"`
	Namespace string `json:"namespace"`
	Action    string `json:"action"`
	Target    string `json:"target"`
	Status    string `json:"status"`
	Detail    string `json:"detail,omitempty"`
}

func (s *masterServer) audit(user, namespace, action, target, status, detail string) {
	if s.auditPath == "" {
		return
	}
	entry := auditEntry{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		User:      user,
		Namespace: namespace,
		Action:    action,
		Target:    target,
		Status:    status,
		Detail:    detail,
	}
	raw, _ := json.Marshal(entry)
	f, err := os.OpenFile(s.auditPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(raw, '\n'))
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		path := r.URL.Path
		masterHTTPRequests.WithLabelValues(path, r.Method, strconv.Itoa(rec.status)).Inc()
		masterHTTPDuration.WithLabelValues(path, r.Method).Observe(time.Since(start).Seconds())
	})
}
