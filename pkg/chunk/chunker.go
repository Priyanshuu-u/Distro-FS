package chunk

import (
	"fmt"
	"io"
)

type Chunker struct {
	r         io.Reader
	chunkSize int
	index     int
}

func NewChunker(r io.Reader, chunkSize int) *Chunker {
	if chunkSize <= 0 {
		chunkSize = 64 * 1024 * 1024
	}
	return &Chunker{r: r, chunkSize: chunkSize}
}

func (c *Chunker) Next() ([]byte, int, error) {
	buf := make([]byte, c.chunkSize)
	n, err := io.ReadFull(c.r, buf)
	if err == io.EOF {
		return nil, 0, io.EOF
	}
	if err == io.ErrUnexpectedEOF {
		out := make([]byte, n)
		copy(out, buf[:n])
		idx := c.index
		c.index++
		return out, idx, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("read chunk: %w", err)
	}

	idx := c.index
	c.index++
	return buf, idx, nil
}
