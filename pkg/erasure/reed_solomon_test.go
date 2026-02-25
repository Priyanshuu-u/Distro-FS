package erasure

import "testing"

func TestEncodeDecode(t *testing.T) {
	enc, err := NewEncoder(4, 2)
	if err != nil {
		t.Fatalf("new encoder: %v", err)
	}

	original := []byte("distributed systems are fun when tests pass")
	shards, originalLen, err := enc.Encode(original)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	shards[1] = nil
	shards[4] = nil

	decoded, err := enc.Decode(shards, originalLen)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(decoded) != string(original) {
		t.Fatalf("decoded mismatch: got %q", string(decoded))
	}
}
