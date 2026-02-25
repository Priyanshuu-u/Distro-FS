package distrofs

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Client struct {
	master string
	http   *http.Client
}

func New(master string) *Client {
	return &Client{
		master: strings.TrimRight(master, "/"),
		http:   &http.Client{Timeout: 30 * time.Second},
	}
}

type UploadResult struct {
	FileID string `json:"file_id"`
}

func (c *Client) Upload(path string, chunkSize int64) (*UploadResult, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	req := map[string]any{
		"filename":           filepath.Base(path),
		"file_size":          info.Size(),
		"chunk_size":         chunkSize,
		"replication_factor": 3,
	}
	raw, _ := json.Marshal(req)
	resp, err := c.http.Post(c.master+"/v1/files/upload-plan", "application/json", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("upload-plan failed: %s", strings.TrimSpace(string(body)))
	}
	var out UploadResult
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}
