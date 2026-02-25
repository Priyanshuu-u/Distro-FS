package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"distro-fs/pkg/chunk"
	"distro-fs/pkg/model"
	"distro-fs/pkg/observability"
	"distro-fs/pkg/storage"
	pb "distro-fs/proto/gen"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type workerServer struct {
	pb.UnimplementedWorkerServiceServer

	id         string
	grpcAddr   string
	httpAddr   string
	masterGRPC string
	masterHTTP string
	store      *storage.LocalStorage
	cache      *storage.LRUCache
	httpClient *http.Client

	masterConn   *grpc.ClientConn
	masterClient pb.MasterServiceClient
}

var (
	workerChunksTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_worker_chunks_total",
		Help: "Chunks stored on this worker.",
	})
	workerStorageUsed = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_worker_storage_used_bytes",
		Help: "Used storage bytes on this worker.",
	})
	workerStorageTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "distrofs_worker_storage_total_bytes",
		Help: "Total storage bytes on this worker.",
	})
	workerHTTPRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "distrofs_worker_http_requests_total",
		Help: "HTTP requests handled by worker.",
	}, []string{"path", "method", "code"})
	workerHTTPDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "distrofs_worker_http_request_duration_seconds",
		Help:    "Worker HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"path", "method"})
)

func main() {
	var (
		id         = flag.String("id", "", "worker id")
		grpcPort   = flag.Int("grpc-port", 9000, "grpc listen port")
		httpPort   = flag.Int("http-port", 9001, "http listen port")
		master     = flag.String("master", "", "master address (deprecated; accepts host:port for gRPC or http:// URL)")
		masterGRPC = flag.String("master-grpc", "localhost:8080", "master gRPC address")
		masterHTTP = flag.String("master-http", "http://localhost:8081", "master HTTP base URL")
		dataDir    = flag.String("data-dir", "./data/worker", "worker storage directory")
		cacheSize  = flag.Int64("cache-size", 1<<30, "cache size in bytes")
	)
	flag.Parse()

	prometheus.MustRegister(
		workerChunksTotal,
		workerStorageUsed,
		workerStorageTotal,
		workerHTTPRequests,
		workerHTTPDuration,
	)

	traceShutdown, err := observability.InitTracing("distrofs-worker")
	if err != nil {
		log.Printf("tracing init failed: %v", err)
	}

	if *master != "" {
		if strings.Contains(*master, "://") {
			*masterHTTP = *master
		} else {
			*masterGRPC = *master
		}
	}

	if *id == "" {
		*id = "worker-" + uuid.NewString()[:8]
	}
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data dir: %v", err)
	}
	local, err := storage.NewLocalStorage(filepath.Clean(*dataDir))
	if err != nil {
		log.Fatalf("init local storage: %v", err)
	}

	s := &workerServer{
		id:         *id,
		grpcAddr:   fmt.Sprintf("localhost:%d", *grpcPort),
		httpAddr:   fmt.Sprintf("http://localhost:%d", *httpPort),
		masterGRPC: *masterGRPC,
		masterHTTP: strings.TrimRight(*masterHTTP, "/"),
		store:      local,
		cache:      storage.NewLRUCache(*cacheSize),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}

	if err := s.connectMasterGRPC(); err != nil {
		log.Printf("master grpc unavailable, falling back to HTTP: %v", err)
	}

	if err := s.register(); err != nil {
		log.Fatalf("register worker: %v", err)
	}

	stopCh := make(chan struct{})
	go s.heartbeatLoop(stopCh)
	go s.metricsLoop()
	go s.startGRPCServer(*grpcPort)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/v1/chunks", s.handleListChunks)
	mux.HandleFunc("/v1/chunks/", s.handleChunkByID)
	mux.Handle("/metrics", promhttp.Handler())

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", *httpPort),
		Handler: metricsMiddleware(otelhttp.NewHandler(logRequest(mux), "worker-http")),
	}

	go func() {
		log.Printf("worker %s http listening on :%d", s.id, *httpPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("worker server: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
	close(stopCh)
	if s.masterConn != nil {
		_ = s.masterConn.Close()
	}
	_ = server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if traceShutdown != nil {
		_ = traceShutdown(ctx)
	}
}

func (s *workerServer) connectMasterGRPC() error {
	conn, err := grpc.NewClient(s.masterGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	s.masterConn = conn
	s.masterClient = pb.NewMasterServiceClient(conn)
	return nil
}

func (s *workerServer) startGRPCServer(port int) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("grpc listen failed: %v", err)
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(256*1024*1024),
		grpc.MaxSendMsgSize(256*1024*1024),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	pb.RegisterWorkerServiceServer(server, s)
	log.Printf("worker %s grpc listening on :%d", s.id, port)
	if err := server.Serve(lis); err != nil {
		log.Fatalf("grpc serve failed: %v", err)
	}
}

func (s *workerServer) register() error {
	if s.masterClient != nil {
		return s.registerGRPC()
	}
	return s.registerHTTP()
}

func (s *workerServer) registerGRPC() error {
	total, used, err := s.store.GetSpaceInfo()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := s.masterClient.RegisterNode(ctx, &pb.RegisterRequest{
		NodeId:     s.id,
		Address:    s.grpcAddr,
		NodeType:   "worker",
		TotalSpace: total,
		UsedSpace:  used,
	})
	if err != nil {
		return err
	}
	if !resp.GetSuccess() {
		return fmt.Errorf("register failed: %s", resp.GetMessage())
	}
	return nil
}

func (s *workerServer) registerHTTP() error {
	total, used, err := s.store.GetSpaceInfo()
	if err != nil {
		return err
	}
	payload := model.NodeInfo{
		NodeID:            s.id,
		Address:           s.grpcAddr,
		NodeType:          "worker",
		Status:            "active",
		TotalSpace:        total,
		UsedSpace:         used,
		LastHeartbeatUnix: time.Now().Unix(),
	}
	raw, _ := json.Marshal(payload)
	resp, err := s.httpClient.Post(s.masterHTTP+"/v1/nodes/register", "application/json", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register failed: %s", strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *workerServer) heartbeatLoop(stopCh <-chan struct{}) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			s.sendHeartbeat()
		}
	}
}

func (s *workerServer) metricsLoop() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		s.updateMetrics()
	}
}

func (s *workerServer) updateMetrics() {
	total, used, err := s.store.GetSpaceInfo()
	if err == nil {
		workerStorageTotal.Set(float64(total))
		workerStorageUsed.Set(float64(used))
	}
	chunks, err := s.store.ListChunks()
	if err == nil {
		workerChunksTotal.Set(float64(len(chunks)))
	}
}

func (s *workerServer) sendHeartbeat() {
	if s.masterClient != nil {
		s.sendHeartbeatGRPC()
		return
	}
	s.sendHeartbeatHTTP()
}

func (s *workerServer) sendHeartbeatGRPC() {
	total, used, err := s.store.GetSpaceInfo()
	if err != nil {
		log.Printf("space info: %v", err)
		return
	}
	chunks, err := s.store.ListChunks()
	if err != nil {
		log.Printf("list chunks: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = s.masterClient.Heartbeat(ctx, &pb.HeartbeatRequest{
		NodeId:     s.id,
		TotalSpace: total,
		UsedSpace:  used,
		ChunkIds:   chunks,
	})
	if err != nil {
		log.Printf("heartbeat error: %v", err)
	}
}

func (s *workerServer) sendHeartbeatHTTP() {
	total, used, err := s.store.GetSpaceInfo()
	if err != nil {
		log.Printf("space info: %v", err)
		return
	}
	chunks, err := s.store.ListChunks()
	if err != nil {
		log.Printf("list chunks: %v", err)
		return
	}
	payload := map[string]any{
		"node_id":     s.id,
		"total_space": total,
		"used_space":  used,
		"chunk_ids":   chunks,
	}
	raw, _ := json.Marshal(payload)
	resp, err := s.httpClient.Post(s.masterHTTP+"/v1/nodes/heartbeat", "application/json", bytes.NewReader(raw))
	if err != nil {
		log.Printf("heartbeat error: %v", err)
		return
	}
	_ = resp.Body.Close()
}

func (s *workerServer) StoreChunk(stream grpc.ClientStreamingServer[pb.StoreChunkRequest, pb.StoreChunkResponse]) error {
	var (
		meta   *pb.ChunkMetadata
		buffer []byte
	)
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if m := msg.GetMetadata(); m != nil {
			meta = m
			continue
		}
		if data := msg.GetChunkData(); data != nil {
			buffer = append(buffer, data...)
		}
	}
	if meta == nil {
		return fmt.Errorf("missing chunk metadata")
	}
	if meta.GetSize() > 0 && int64(len(buffer)) != meta.GetSize() {
		return fmt.Errorf("chunk size mismatch expected=%d got=%d", meta.GetSize(), len(buffer))
	}
	if err := s.store.StoreChunk(meta.GetChunkId(), buffer); err != nil {
		return err
	}
	s.cache.Put(meta.GetChunkId(), buffer)
	return stream.SendAndClose(&pb.StoreChunkResponse{
		Success:  true,
		ChunkId:  meta.GetChunkId(),
		Checksum: chunk.ChecksumSHA256(buffer),
	})
}

func (s *workerServer) GetChunk(req *pb.GetChunkRequest, stream grpc.ServerStreamingServer[pb.GetChunkResponse]) error {
	chunkID := req.GetChunkId()
	data, ok := s.cache.Get(chunkID)
	if !ok {
		var err error
		data, err = s.store.GetChunk(chunkID)
		if err != nil {
			return err
		}
		s.cache.Put(chunkID, data)
	}
	const batch = 1024 * 1024
	for i := 0; i < len(data); i += batch {
		end := i + batch
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&pb.GetChunkResponse{ChunkData: data[i:end]}); err != nil {
			return err
		}
	}
	return nil
}

func (s *workerServer) DeleteChunk(ctx context.Context, req *pb.DeleteChunkRequest) (*pb.DeleteChunkResponse, error) {
	s.cache.Remove(req.GetChunkId())
	if err := s.store.DeleteChunk(req.GetChunkId()); err != nil {
		return &pb.DeleteChunkResponse{Success: false}, err
	}
	return &pb.DeleteChunkResponse{Success: true}, nil
}

func (s *workerServer) ListChunks(ctx context.Context, req *pb.ListChunksRequest) (*pb.ListChunksResponse, error) {
	chunks, err := s.store.ListChunks()
	if err != nil {
		return nil, err
	}
	return &pb.ListChunksResponse{ChunkIds: chunks}, nil
}

func (s *workerServer) ReplicateChunk(ctx context.Context, req *pb.ReplicateChunkRequest) (*pb.ReplicateChunkResponse, error) {
	data, err := s.store.GetChunk(req.GetChunkId())
	if err != nil {
		return nil, err
	}
	target := normalizeRPCAddress(req.GetTargetAddress())
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := pb.NewWorkerServiceClient(conn)
	stream, err := client.StoreChunk(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&pb.StoreChunkRequest{
		Data: &pb.StoreChunkRequest_Metadata{
			Metadata: &pb.ChunkMetadata{
				ChunkId:    req.GetChunkId(),
				FileId:     req.GetFileId(),
				ChunkIndex: req.GetChunkIndex(),
				Size:       int64(len(data)),
			},
		},
	}); err != nil {
		return nil, err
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
			return nil, err
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return nil, err
	}
	return &pb.ReplicateChunkResponse{
		Success:  resp.GetSuccess(),
		Checksum: resp.GetChecksum(),
	}, nil
}

func (s *workerServer) VerifyChunk(ctx context.Context, req *pb.VerifyChunkRequest) (*pb.VerifyChunkResponse, error) {
	data, err := s.store.GetChunk(req.GetChunkId())
	if err != nil {
		return &pb.VerifyChunkResponse{Valid: false}, err
	}
	return &pb.VerifyChunkResponse{Valid: chunk.ChecksumSHA256(data) == req.GetExpectedChecksum()}, nil
}

func (s *workerServer) HealthCheck(ctx context.Context, req *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	total, used, err := s.store.GetSpaceInfo()
	if err != nil {
		return nil, err
	}
	return &pb.HealthCheckResponse{
		Healthy:    true,
		TotalSpace: total,
		UsedSpace:  used,
	}, nil
}

func (s *workerServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	total, used, _ := s.store.GetSpaceInfo()
	writeJSON(w, http.StatusOK, map[string]any{
		"healthy":     true,
		"node_id":     s.id,
		"total_space": total,
		"used_space":  used,
	})
}

func (s *workerServer) handleListChunks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	chunks, err := s.store.ListChunks()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"chunks": chunks})
}

func (s *workerServer) handleChunkByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/chunks/")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "chunk id required"})
		return
	}

	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := s.store.StoreChunk(id, body); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.cache.Put(id, body)
		writeJSON(w, http.StatusOK, map[string]any{
			"success":  true,
			"checksum": chunk.ChecksumSHA256(body),
		})
	case http.MethodGet:
		if data, ok := s.cache.Get(id); ok {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
			return
		}
		data, err := s.store.GetChunk(id)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		s.cache.Put(id, data)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case http.MethodDelete:
		s.cache.Remove(id)
		if err := s.store.DeleteChunk(id); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"success": true})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func normalizeRPCAddress(addr string) string {
	if strings.Contains(addr, "://") {
		addr = strings.TrimPrefix(strings.TrimPrefix(addr, "http://"), "https://")
	}
	return addr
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
		workerHTTPRequests.WithLabelValues(path, r.Method, strconv.Itoa(rec.status)).Inc()
		workerHTTPDuration.WithLabelValues(path, r.Method).Observe(time.Since(start).Seconds())
	})
}
