package raft

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
)

const (
	raftKeyHardState = "raft:hardstate"
	raftKeyFirst     = "raft:log:first"
	raftKeyLast      = "raft:log:last"
	raftKeySnapMeta  = "raft:snap:meta"
	raftKeySnapData  = "raft:snap:data"
)

type badgerStorage struct {
	db *badger.DB
}

func NewBadgerStorage(path string) (Storage, error) {
	opts := badger.DefaultOptions(filepath.Clean(path))
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &badgerStorage{db: db}, nil
}

func (s *badgerStorage) LoadHardState() (uint64, string, error) {
	var term uint64
	var votedFor string
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(raftKeyHardState))
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			var hs struct {
				Term     uint64 `json:"term"`
				VotedFor string `json:"voted_for"`
			}
			if err := json.Unmarshal(v, &hs); err != nil {
				return err
			}
			term = hs.Term
			votedFor = hs.VotedFor
			return nil
		})
	})
	if err != nil {
		if err == badger.ErrKeyNotFound {
			return 0, "", nil
		}
		return 0, "", err
	}
	return term, votedFor, nil
}

func (s *badgerStorage) SaveHardState(term uint64, votedFor string) error {
	raw, err := json.Marshal(map[string]any{
		"term":      term,
		"voted_for": votedFor,
	})
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte(raftKeyHardState), raw)
	})
}

func (s *badgerStorage) FirstIndex() (uint64, error) {
	val, err := s.getUint64(raftKeyFirst)
	if err == badger.ErrKeyNotFound {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return val, nil
}

func (s *badgerStorage) LastIndex() (uint64, error) {
	val, err := s.getUint64(raftKeyLast)
	if err == badger.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return val, nil
}

func (s *badgerStorage) GetEntry(index uint64) (LogEntry, error) {
	var entry LogEntry
	key := logKey(index)
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			return json.Unmarshal(v, &entry)
		})
	})
	if err != nil {
		return LogEntry{}, err
	}
	return entry, nil
}

func (s *badgerStorage) Append(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return s.db.Update(func(txn *badger.Txn) error {
		first, err := getUint64Txn(txn, raftKeyFirst)
		if err == badger.ErrKeyNotFound {
			first = 0
		} else if err != nil {
			return err
		}
		last, err := getUint64Txn(txn, raftKeyLast)
		if err == badger.ErrKeyNotFound {
			last = 0
		} else if err != nil {
			return err
		}
		for _, entry := range entries {
			raw, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err := txn.Set(logKey(entry.Index), raw); err != nil {
				return err
			}
			if entry.Index > last {
				last = entry.Index
			}
			if first == 0 || entry.Index < first {
				first = entry.Index
			}
		}
		if err := s.setUint64(txn, raftKeyLast, last); err != nil {
			return err
		}
		if first > 0 {
			if err := s.setUint64(txn, raftKeyFirst, first); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *badgerStorage) TruncateSuffix(from uint64) error {
	if from == 0 {
		return nil
	}
	return s.db.Update(func(txn *badger.Txn) error {
		last, _ := s.LastIndex()
		for idx := from; idx <= last; idx++ {
			if err := txn.Delete(logKey(idx)); err != nil && err != badger.ErrKeyNotFound {
				return err
			}
		}
		if from <= last {
			if err := s.setUint64(txn, raftKeyLast, from-1); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *badgerStorage) TruncatePrefix(to uint64) error {
	if to == 0 {
		return nil
	}
	return s.db.Update(func(txn *badger.Txn) error {
		first, _ := s.FirstIndex()
		last, _ := s.LastIndex()
		for idx := first; idx <= to && idx <= last; idx++ {
			if err := txn.Delete(logKey(idx)); err != nil && err != badger.ErrKeyNotFound {
				return err
			}
		}
		if to >= first {
			if err := s.setUint64(txn, raftKeyFirst, to+1); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *badgerStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Set([]byte(raftKeySnapMeta), metaRaw); err != nil {
			return err
		}
		return txn.Set([]byte(raftKeySnapData), data)
	})
}

func (s *badgerStorage) LoadSnapshot() (SnapshotMeta, []byte, error) {
	var meta SnapshotMeta
	var data []byte
	err := s.db.View(func(txn *badger.Txn) error {
		metaItem, err := txn.Get([]byte(raftKeySnapMeta))
		if err != nil {
			return err
		}
		if err := metaItem.Value(func(v []byte) error {
			return json.Unmarshal(v, &meta)
		}); err != nil {
			return err
		}
		dataItem, err := txn.Get([]byte(raftKeySnapData))
		if err != nil {
			return err
		}
		return dataItem.Value(func(v []byte) error {
			data = append([]byte(nil), v...)
			return nil
		})
	})
	if err != nil {
		return SnapshotMeta{}, nil, err
	}
	return meta, data, nil
}

func (s *badgerStorage) Close() error {
	return s.db.Close()
}

func (s *badgerStorage) getUint64(key string) (uint64, error) {
	var out uint64
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			if len(v) != 8 {
				return fmt.Errorf("invalid uint64 value")
			}
			out = binary.BigEndian.Uint64(v)
			return nil
		})
	})
	return out, err
}

func (s *badgerStorage) setUint64(txn *badger.Txn, key string, value uint64) error {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, value)
	return txn.Set([]byte(key), buf)
}

func getUint64Txn(txn *badger.Txn, key string) (uint64, error) {
	item, err := txn.Get([]byte(key))
	if err != nil {
		return 0, err
	}
	var out uint64
	err = item.Value(func(v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("invalid uint64 value")
		}
		out = binary.BigEndian.Uint64(v)
		return nil
	})
	return out, err
}

func logKey(index uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, index)
	return append([]byte("raft:log:"), buf...)
}
