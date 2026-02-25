package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

type Node struct {
	mu        sync.RWMutex
	cfg       Config
	transport Transport
	sm        StateMachine
	storage   Storage

	state       State
	currentTerm uint64
	votedFor    string

	log     []LogEntry
	logBase uint64

	commitIndex uint64
	lastApplied uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	resetElectionCh chan struct{}
	stopCh          chan struct{}
	applyCh         chan ApplyMsg

	wg  sync.WaitGroup
	rng *rand.Rand
}

func NewNode(cfg Config, transport Transport, sm StateMachine) *Node {
	cfg = cfg.withDefaults()
	if cfg.Storage == nil {
		cfg.Storage = NewMemoryStorage()
	}
	n := &Node{
		cfg:             cfg,
		transport:       transport,
		sm:              sm,
		storage:         cfg.Storage,
		state:           StateFollower,
		nextIndex:       make(map[string]uint64),
		matchIndex:      make(map[string]uint64),
		resetElectionCh: make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		applyCh:         make(chan ApplyMsg, 1024),
		rng:             rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	n.loadFromStorage()
	return n
}

func (n *Node) Start() {
	n.wg.Add(2)
	go n.mainLoop()
	go n.applyLoop()
}

func (n *Node) Stop() {
	select {
	case <-n.stopCh:
		return
	default:
		close(n.stopCh)
	}
	n.wg.Wait()
}

func (n *Node) ApplyCh() <-chan ApplyMsg {
	return n.applyCh
}

func (n *Node) State() (uint64, State) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm, n.state
}

func (n *Node) Propose(commandType string, data []byte) (uint64, uint64, bool) {
	n.mu.Lock()
	if n.state != StateLeader {
		term := n.currentTerm
		n.mu.Unlock()
		return 0, term, false
	}

	index := n.logBase + uint64(len(n.log))
	entry := LogEntry{
		Index:       index,
		Term:        n.currentTerm,
		CommandType: commandType,
		Data:        cloneBytes(data),
	}
	if err := n.storage.Append([]LogEntry{entry}); err != nil {
		term := n.currentTerm
		n.mu.Unlock()
		return 0, term, false
	}
	n.log = append(n.log, entry)
	term := n.currentTerm
	if len(n.cfg.Peers) == 0 {
		n.commitIndex = index
	}
	n.mu.Unlock()

	n.replicateAll()
	return index, term, true
}

func (n *Node) HandleRequestVote(req *VoteRequest) *VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return &VoteResponse{Term: n.currentTerm, VoteGranted: false}
	}

	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term)
		n.votedFor = ""
		_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
	}

	lastIndex, lastTerm := n.lastLogLocked()
	upToDate := req.LastLogTerm > lastTerm || (req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIndex)

	granted := false
	if upToDate && (n.votedFor == "" || n.votedFor == req.CandidateID) {
		n.votedFor = req.CandidateID
		_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
		granted = true
		n.signalElectionReset()
	}

	return &VoteResponse{
		Term:        n.currentTerm,
		VoteGranted: granted,
	}
}

func (n *Node) HandleAppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return &AppendEntriesResponse{
			Term:       n.currentTerm,
			Success:    false,
			MatchIndex: n.lastLogIndexLocked(),
		}
	}

	if req.Term > n.currentTerm || n.state != StateFollower {
		n.becomeFollowerLocked(req.Term)
		n.votedFor = ""
		_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
	}
	n.signalElectionReset()

	if req.PrevLogIndex < n.logBase {
		return &AppendEntriesResponse{
			Term:       n.currentTerm,
			Success:    false,
			MatchIndex: n.logBase,
		}
	}
	if req.PrevLogIndex > n.lastLogIndexLocked() {
		return &AppendEntriesResponse{
			Term:       n.currentTerm,
			Success:    false,
			MatchIndex: n.lastLogIndexLocked(),
		}
	}

	if req.PrevLogIndex >= n.logBase {
		term, ok := n.logTermLocked(req.PrevLogIndex)
		if !ok || (req.PrevLogIndex > 0 && term != req.PrevLogTerm) {
			matchIndex := uint64(0)
			if req.PrevLogIndex > 0 {
				matchIndex = req.PrevLogIndex - 1
			}
			return &AppendEntriesResponse{
				Term:       n.currentTerm,
				Success:    false,
				MatchIndex: matchIndex,
			}
		}
	}

	insertAt := req.PrevLogIndex + 1
	for i, incoming := range req.Entries {
		curIdx := insertAt + uint64(i)
		existing, ok := n.logEntryLocked(curIdx)
		if ok && existing.Term != incoming.Term {
			_ = n.storage.TruncateSuffix(curIdx)
			n.truncateSuffixLocked(curIdx)
		}
		if !ok || curIdx > n.lastLogIndexLocked() {
			entry := LogEntry{
				Index:       curIdx,
				Term:        incoming.Term,
				CommandType: incoming.CommandType,
				Data:        cloneBytes(incoming.Data),
			}
			if err := n.storage.Append([]LogEntry{entry}); err == nil {
				n.log = append(n.log, entry)
			}
		}
	}

	if req.LeaderCommit > n.commitIndex {
		last := n.lastLogIndexLocked()
		if req.LeaderCommit < last {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = last
		}
	}

	return &AppendEntriesResponse{
		Term:       n.currentTerm,
		Success:    true,
		MatchIndex: n.lastLogIndexLocked(),
	}
}

func (n *Node) HandleInstallSnapshot(meta SnapshotMeta, data []byte) uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	if meta.LastIncludedIndex <= n.logBase {
		return n.currentTerm
	}
	if err := n.storage.SaveSnapshot(meta, data); err != nil {
		return n.currentTerm
	}
	_ = n.storage.TruncatePrefix(meta.LastIncludedIndex)
	n.compactLogLocked(meta.LastIncludedIndex, meta.LastIncludedTerm)
	if n.commitIndex < meta.LastIncludedIndex {
		n.commitIndex = meta.LastIncludedIndex
	}
	if n.lastApplied < meta.LastIncludedIndex {
		n.lastApplied = meta.LastIncludedIndex
	}
	if n.sm != nil && len(data) > 0 {
		_ = n.sm.Restore(data)
	}
	n.signalElectionReset()
	return n.currentTerm
}

func (n *Node) mainLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		default:
		}

		_, state := n.State()
		switch state {
		case StateFollower:
			n.runFollower()
		case StateCandidate:
			n.runCandidate()
		case StateLeader:
			n.runLeader()
		}
	}
}

func (n *Node) runFollower() {
	timer := time.NewTimer(n.randomElectionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-timer.C:
			n.mu.Lock()
			n.state = StateCandidate
			n.mu.Unlock()
			return
		case <-n.resetElectionCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(n.randomElectionTimeout())
		}
	}
}

func (n *Node) runCandidate() {
	n.mu.Lock()
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.cfg.NodeID
	_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
	lastIndex, lastTerm := n.lastLogLocked()
	n.mu.Unlock()

	votes := 1
	majority := ((len(n.cfg.Peers) + 1) / 2) + 1
	resCh := make(chan *VoteResponse, len(n.cfg.Peers))

	for _, peer := range n.cfg.Peers {
		go func(peerID string) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			resp, err := n.transport.RequestVote(ctx, peerID, &VoteRequest{
				Term:         term,
				CandidateID:  n.cfg.NodeID,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				resCh <- nil
				return
			}
			resCh <- resp
		}(peer)
	}

	timer := time.NewTimer(n.randomElectionTimeout())
	defer timer.Stop()

	for {
		if votes >= majority {
			n.mu.Lock()
			if n.state == StateCandidate && n.currentTerm == term {
				n.state = StateLeader
				last := n.lastLogIndexLocked() + 1
				for _, peer := range n.cfg.Peers {
					n.nextIndex[peer] = last
					n.matchIndex[peer] = 0
				}
			}
			n.mu.Unlock()
			return
		}

		select {
		case <-n.stopCh:
			return
		case <-timer.C:
			return
		case <-n.resetElectionCh:
			n.mu.Lock()
			if n.state == StateCandidate {
				n.state = StateFollower
			}
			n.mu.Unlock()
			return
		case resp := <-resCh:
			if resp == nil {
				continue
			}
			n.mu.Lock()
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term)
				n.votedFor = ""
				_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
				n.mu.Unlock()
				return
			}
			if n.state != StateCandidate || n.currentTerm != term {
				n.mu.Unlock()
				return
			}
			if resp.VoteGranted {
				votes++
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) runLeader() {
	n.replicateAll()
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			_, state := n.State()
			if state != StateLeader {
				return
			}
			n.replicateAll()
		}
	}
}

func (n *Node) replicateAll() {
	for _, peer := range n.cfg.Peers {
		go n.replicateToPeer(peer)
	}
}

func (n *Node) replicateToPeer(peer string) {
	n.mu.RLock()
	if n.state != StateLeader {
		n.mu.RUnlock()
		return
	}

	next := n.nextIndex[peer]
	if next == 0 {
		next = n.logBase + 1
	}
	if next <= n.logBase {
		meta, data, err := n.storage.LoadSnapshot()
		n.mu.RUnlock()
		if err != nil || meta.LastIncludedIndex == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := n.transport.InstallSnapshot(ctx, peer, meta, data); err != nil {
			return
		}
		n.mu.Lock()
		n.nextIndex[peer] = meta.LastIncludedIndex + 1
		n.matchIndex[peer] = meta.LastIncludedIndex
		n.mu.Unlock()
		return
	}

	prev := next - 1
	prevTerm, ok := n.logTermLocked(prev)
	if !ok {
		n.mu.RUnlock()
		return
	}
	term := n.currentTerm

	var entries []LogEntry
	if next <= n.lastLogIndexLocked() {
		entries = make([]LogEntry, 0, n.lastLogIndexLocked()-next+1)
		for idx := next; idx <= n.lastLogIndexLocked(); idx++ {
			entry, ok := n.logEntryLocked(idx)
			if ok {
				entries = append(entries, entry)
			}
		}
	}
	req := &AppendEntriesRequest{
		Term:         term,
		LeaderID:     n.cfg.NodeID,
		PrevLogIndex: prev,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := n.transport.AppendEntries(ctx, peer, req)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		n.becomeFollowerLocked(resp.Term)
		n.votedFor = ""
		_ = n.storage.SaveHardState(n.currentTerm, n.votedFor)
		return
	}
	if n.state != StateLeader || req.Term != n.currentTerm {
		return
	}
	if resp.Success {
		n.matchIndex[peer] = resp.MatchIndex
		n.nextIndex[peer] = resp.MatchIndex + 1
		n.updateCommitIndexLocked()
		return
	}
	if n.nextIndex[peer] > n.logBase+1 {
		n.nextIndex[peer]--
	}
}

func (n *Node) updateCommitIndexLocked() {
	majority := ((len(n.cfg.Peers) + 1) / 2) + 1
	last := n.lastLogIndexLocked()
	for idx := last; idx > n.commitIndex; idx-- {
		term, ok := n.logTermLocked(idx)
		if !ok || term != n.currentTerm {
			continue
		}
		count := 1
		for _, peer := range n.cfg.Peers {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = idx
			return
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			for {
				n.mu.Lock()
				if n.lastApplied >= n.commitIndex {
					n.maybeSnapshotLocked()
					n.mu.Unlock()
					break
				}
				n.lastApplied++
				entry, ok := n.logEntryLocked(n.lastApplied)
				n.mu.Unlock()
				if !ok {
					continue
				}

				if n.sm != nil {
					_ = n.sm.Apply(entry.CommandType, entry.Data)
				}
				select {
				case n.applyCh <- ApplyMsg{Index: entry.Index, Data: cloneBytes(entry.Data)}:
				default:
				}
			}
		}
	}
}

func (n *Node) maybeSnapshotLocked() {
	if n.sm == nil || n.cfg.SnapshotThreshold == 0 {
		return
	}
	if uint64(len(n.log)) <= n.cfg.SnapshotThreshold {
		return
	}
	if n.lastApplied <= n.logBase {
		return
	}
	term, ok := n.logTermLocked(n.lastApplied)
	if !ok {
		return
	}
	snap, err := n.sm.Snapshot()
	if err != nil {
		return
	}
	meta := SnapshotMeta{
		LastIncludedIndex: n.lastApplied,
		LastIncludedTerm:  term,
	}
	if err := n.storage.SaveSnapshot(meta, snap); err != nil {
		return
	}
	_ = n.storage.TruncatePrefix(n.lastApplied)
	n.compactLogLocked(n.lastApplied, term)
}

func (n *Node) loadFromStorage() {
	term, votedFor, err := n.storage.LoadHardState()
	if err == nil {
		n.currentTerm = term
		n.votedFor = votedFor
	}

	snapMeta, snapData, err := n.storage.LoadSnapshot()
	if err == nil && snapMeta.LastIncludedIndex > 0 {
		n.logBase = snapMeta.LastIncludedIndex
		n.log = []LogEntry{{Index: n.logBase, Term: snapMeta.LastIncludedTerm}}
		n.commitIndex = n.logBase
		n.lastApplied = n.logBase
		if n.sm != nil && len(snapData) > 0 {
			_ = n.sm.Restore(snapData)
		}
	} else {
		n.logBase = 0
		n.log = []LogEntry{{Index: 0, Term: 0}}
	}

	first, errFirst := n.storage.FirstIndex()
	last, errLast := n.storage.LastIndex()
	if errFirst == nil && errLast == nil {
		start := first
		if start < n.logBase+1 {
			start = n.logBase + 1
		}
		for idx := start; idx <= last; idx++ {
			entry, err := n.storage.GetEntry(idx)
			if err != nil {
				continue
			}
			n.log = append(n.log, entry)
		}
	}
}

func (n *Node) lastLogLocked() (uint64, uint64) {
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}

func (n *Node) lastLogIndexLocked() uint64 {
	return n.logBase + uint64(len(n.log)) - 1
}

func (n *Node) logEntryLocked(index uint64) (LogEntry, bool) {
	if index < n.logBase {
		return LogEntry{}, false
	}
	pos := int(index - n.logBase)
	if pos < 0 || pos >= len(n.log) {
		return LogEntry{}, false
	}
	return n.log[pos], true
}

func (n *Node) logTermLocked(index uint64) (uint64, bool) {
	entry, ok := n.logEntryLocked(index)
	if !ok {
		return 0, false
	}
	return entry.Term, true
}

func (n *Node) truncateSuffixLocked(from uint64) {
	if from <= n.logBase {
		n.log = n.log[:1]
		return
	}
	pos := int(from - n.logBase)
	if pos < len(n.log) {
		n.log = n.log[:pos]
	}
}

func (n *Node) compactLogLocked(index uint64, term uint64) {
	if index < n.logBase {
		return
	}
	var suffix []LogEntry
	next := index + 1
	if next <= n.lastLogIndexLocked() {
		start := int(next - n.logBase)
		if start < len(n.log) {
			suffix = append([]LogEntry(nil), n.log[start:]...)
		}
	}
	n.logBase = index
	n.log = []LogEntry{{Index: index, Term: term}}
	if len(suffix) > 0 {
		n.log = append(n.log, suffix...)
	}
	if n.commitIndex < n.logBase {
		n.commitIndex = n.logBase
	}
	if n.lastApplied < n.logBase {
		n.lastApplied = n.logBase
	}
}

func (n *Node) becomeFollowerLocked(term uint64) {
	n.currentTerm = term
	n.state = StateFollower
}

func (n *Node) signalElectionReset() {
	select {
	case n.resetElectionCh <- struct{}{}:
	default:
	}
}

func (n *Node) randomElectionTimeout() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	delta := n.cfg.ElectionMax - n.cfg.ElectionMin
	if delta <= 0 {
		return n.cfg.ElectionMin
	}
	jitter := time.Duration(n.rng.Int63n(int64(delta)))
	return n.cfg.ElectionMin + jitter
}

func cloneBytes(in []byte) []byte {
	if in == nil {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}

type localTransport struct {
	mu    sync.RWMutex
	nodes map[string]*Node
}

func NewLocalTransport() *localTransport {
	return &localTransport{nodes: make(map[string]*Node)}
}

func (t *localTransport) Register(nodeID string, node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[nodeID] = node
}

func (t *localTransport) Unregister(nodeID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.nodes, nodeID)
}

func (t *localTransport) RequestVote(ctx context.Context, peerID string, req *VoteRequest) (*VoteResponse, error) {
	node, err := t.get(peerID)
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	return node.HandleRequestVote(req), nil
}

func (t *localTransport) AppendEntries(ctx context.Context, peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	node, err := t.get(peerID)
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	return node.HandleAppendEntries(req), nil
}

func (t *localTransport) InstallSnapshot(ctx context.Context, peerID string, meta SnapshotMeta, data []byte) error {
	node, err := t.get(peerID)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	node.HandleInstallSnapshot(meta, data)
	return nil
}

func (t *localTransport) get(peerID string) (*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	node, ok := t.nodes[peerID]
	if !ok {
		return nil, errors.New("raft peer not found")
	}
	return node, nil
}
