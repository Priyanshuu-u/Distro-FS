package raft

import (
	"context"
	"fmt"
	"sync"
	"time"

	pb "distro-fs/proto/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type grpcTransport struct {
	mu        sync.Mutex
	peers     map[string]string
	conns     map[string]*grpc.ClientConn
	timeout   time.Duration
	chunkSize int
}

func NewGRPCTransport(peers map[string]string) Transport {
	return &grpcTransport{
		peers:     peers,
		conns:     make(map[string]*grpc.ClientConn),
		timeout:   3 * time.Second,
		chunkSize: 64 * 1024,
	}
}

func (t *grpcTransport) RequestVote(ctx context.Context, peerID string, req *VoteRequest) (*VoteResponse, error) {
	client, err := t.client(peerID)
	if err != nil {
		return nil, err
	}
	resp, err := client.RequestVote(ctx, &pb.VoteRequest{
		Term:         int64(req.Term),
		CandidateId:  req.CandidateID,
		LastLogIndex: int64(req.LastLogIndex),
		LastLogTerm:  int64(req.LastLogTerm),
	})
	if err != nil {
		return nil, err
	}
	return &VoteResponse{Term: uint64(resp.Term), VoteGranted: resp.VoteGranted}, nil
}

func (t *grpcTransport) AppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	client, err := t.client(peerID)
	if err != nil {
		return nil, err
	}
	entries := make([]*pb.LogEntry, 0, len(req.Entries))
	for _, e := range req.Entries {
		entries = append(entries, &pb.LogEntry{
			Term:        int64(e.Term),
			Index:       int64(e.Index),
			Data:        e.Data,
			CommandType: e.CommandType,
		})
	}
	resp, err := client.AppendEntries(ctx, &pb.AppendEntriesRequest{
		Term:         int64(req.Term),
		LeaderId:     req.LeaderID,
		PrevLogIndex: int64(req.PrevLogIndex),
		PrevLogTerm:  int64(req.PrevLogTerm),
		Entries:      entries,
		LeaderCommit: int64(req.LeaderCommit),
	})
	if err != nil {
		return nil, err
	}
	return &AppendEntriesResponse{
		Term:       uint64(resp.Term),
		Success:    resp.Success,
		MatchIndex: uint64(resp.MatchIndex),
	}, nil
}

func (t *grpcTransport) InstallSnapshot(ctx context.Context, peerID string, meta SnapshotMeta, data []byte) error {
	client, err := t.client(peerID)
	if err != nil {
		return err
	}
	stream, err := client.InstallSnapshot(ctx)
	if err != nil {
		return err
	}
	if err := stream.Send(&pb.InstallSnapshotRequest{
		Data: &pb.InstallSnapshotRequest_Metadata{
			Metadata: &pb.SnapshotMetadata{
				Term:              int64(meta.LastIncludedTerm),
				LastIncludedIndex: int64(meta.LastIncludedIndex),
				LastIncludedTerm:  int64(meta.LastIncludedTerm),
				Size:              int64(len(data)),
			},
		},
	}); err != nil {
		return err
	}
	for offset := 0; offset < len(data); offset += t.chunkSize {
		end := offset + t.chunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&pb.InstallSnapshotRequest{
			Data: &pb.InstallSnapshotRequest_SnapshotData{
				SnapshotData: data[offset:end],
			},
		}); err != nil {
			return err
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

func (t *grpcTransport) client(peerID string) (pb.RaftServiceClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	addr, ok := t.peers[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", peerID)
	}
	conn, ok := t.conns[peerID]
	if !ok {
		var err error
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		t.conns[peerID] = conn
	}
	return pb.NewRaftServiceClient(conn), nil
}
