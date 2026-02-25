package raft

import (
	"errors"
	"sync"
)

type memoryStorage struct {
	mu       sync.RWMutex
	term     uint64
	votedFor string
	logs     map[uint64]LogEntry
	first    uint64
	last     uint64
	snapMeta SnapshotMeta
	snapData []byte
}

func NewMemoryStorage() Storage {
	s := &memoryStorage{
		logs:  make(map[uint64]LogEntry),
		first: 1,
		last:  0,
	}
	return s
}

func (s *memoryStorage) LoadHardState() (uint64, string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.term, s.votedFor, nil
}

func (s *memoryStorage) SaveHardState(term uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.term = term
	s.votedFor = votedFor
	return nil
}

func (s *memoryStorage) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.first, nil
}

func (s *memoryStorage) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.last, nil
}

func (s *memoryStorage) GetEntry(index uint64) (LogEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.logs[index]
	if !ok {
		return LogEntry{}, errors.New("entry not found")
	}
	return entry, nil
}

func (s *memoryStorage) Append(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range entries {
		s.logs[entry.Index] = entry
		if s.last < entry.Index {
			s.last = entry.Index
		}
		if s.first == 0 {
			s.first = entry.Index
		}
	}
	if s.first == 0 {
		s.first = 1
	}
	return nil
}

func (s *memoryStorage) TruncateSuffix(from uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if from == 0 {
		return nil
	}
	for idx := from; idx <= s.last; idx++ {
		delete(s.logs, idx)
	}
	if from <= s.last {
		if from == 0 {
			s.last = 0
		} else {
			s.last = from - 1
		}
	}
	if s.last < s.first {
		s.first = s.last + 1
	}
	return nil
}

func (s *memoryStorage) TruncatePrefix(to uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if to == 0 {
		return nil
	}
	for idx := s.first; idx <= to; idx++ {
		delete(s.logs, idx)
	}
	if s.first <= to {
		s.first = to + 1
	}
	if s.last < s.first {
		s.last = s.first - 1
	}
	return nil
}

func (s *memoryStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapMeta = meta
	s.snapData = append([]byte(nil), data...)
	return nil
}

func (s *memoryStorage) LoadSnapshot() (SnapshotMeta, []byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.snapMeta.LastIncludedIndex == 0 && len(s.snapData) == 0 {
		return SnapshotMeta{}, nil, errors.New("snapshot not found")
	}
	return s.snapMeta, append([]byte(nil), s.snapData...), nil
}

func (s *memoryStorage) Close() error {
	return nil
}
