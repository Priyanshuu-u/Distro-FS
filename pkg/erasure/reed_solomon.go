package erasure

import (
	"fmt"

	"github.com/klauspost/reedsolomon"
)

type Encoder struct {
	dataShards   int
	parityShards int
	codec        reedsolomon.Encoder
}

func NewEncoder(dataShards, parityShards int) (*Encoder, error) {
	if dataShards <= 0 || parityShards <= 0 {
		return nil, fmt.Errorf("invalid shard config data=%d parity=%d", dataShards, parityShards)
	}

	codec, err := reedsolomon.New(dataShards, parityShards)
	if err != nil {
		return nil, err
	}

	return &Encoder{
		dataShards:   dataShards,
		parityShards: parityShards,
		codec:        codec,
	}, nil
}

func (e *Encoder) Encode(data []byte) ([][]byte, int, error) {
	shardSize := (len(data) + e.dataShards - 1) / e.dataShards
	padded := make([]byte, shardSize*e.dataShards)
	copy(padded, data)

	shards := make([][]byte, e.dataShards+e.parityShards)
	for i := 0; i < e.dataShards; i++ {
		start := i * shardSize
		shards[i] = padded[start : start+shardSize]
	}
	for i := e.dataShards; i < len(shards); i++ {
		shards[i] = make([]byte, shardSize)
	}

	if err := e.codec.Encode(shards); err != nil {
		return nil, 0, err
	}
	return shards, len(data), nil
}

func (e *Encoder) Decode(shards [][]byte, originalLen int) ([]byte, error) {
	if len(shards) != e.dataShards+e.parityShards {
		return nil, fmt.Errorf("unexpected shard count: %d", len(shards))
	}
	if err := e.codec.Reconstruct(shards); err != nil {
		return nil, err
	}
	ok, err := e.codec.Verify(shards)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("erasure verify failed")
	}

	out := make([]byte, 0, e.dataShards*len(shards[0]))
	for i := 0; i < e.dataShards; i++ {
		out = append(out, shards[i]...)
	}
	if originalLen < 0 || originalLen > len(out) {
		return nil, fmt.Errorf("invalid original length %d", originalLen)
	}
	return out[:originalLen], nil
}

func (e *Encoder) StorageOverhead() float64 {
	return float64(e.dataShards+e.parityShards) / float64(e.dataShards)
}

func (e *Encoder) MinimumShards() int {
	return e.dataShards
}
