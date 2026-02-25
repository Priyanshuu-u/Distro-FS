package chunk

import (
	"bytes"
	"io"
	"testing"
)

func TestChunker(t *testing.T) {
	data := bytes.Repeat([]byte("a"), 10)
	ch := NewChunker(bytes.NewReader(data), 4)

	var total int
	for {
		part, _, err := ch.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		total += len(part)
	}

	if total != 10 {
		t.Fatalf("expected 10 bytes, got %d", total)
	}
}

func TestCompressionRoundTrip(t *testing.T) {
	original := bytes.Repeat([]byte("distrofs"), 128)
	compressed, err := Compress(original)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	restored, err := Decompress(compressed)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	if !bytes.Equal(restored, original) {
		t.Fatal("round trip mismatch")
	}
}

func TestEncryptionRoundTrip(t *testing.T) {
	key := bytes.Repeat([]byte{1}, AES256KeySize)
	original := []byte("hello-raft")
	enc, err := EncryptAESGCM(key, original)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	dec, err := DecryptAESGCM(key, enc)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(dec, original) {
		t.Fatal("plaintext mismatch")
	}
}
