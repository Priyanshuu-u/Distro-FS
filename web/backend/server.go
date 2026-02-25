package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type statusPayload map[string]any

type nodeInfo struct {
	NodeID            string   `json:"node_id"`
	Address           string   `json:"address"`
	NodeType          string   `json:"node_type"`
	Status            string   `json:"status"`
	TotalSpace        int64    `json:"total_space"`
	UsedSpace         int64    `json:"used_space"`
	LastHeartbeatUnix int64    `json:"last_heartbeat_unix"`
	Chunks            []string `json:"chunks"`
}

type event struct {
	Timestamp int64  `json:"ts"`
	Level     string `json:"level"`
	Kind      string `json:"kind"`
	Message   string `json:"message"`
}

type eventBuffer struct {
	mu    sync.Mutex
	limit int
	items []event
}

func newEventBuffer(limit int) *eventBuffer {
	return &eventBuffer{limit: limit}
}

func (b *eventBuffer) add(ev event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.items = append(b.items, ev)
	if len(b.items) > b.limit {
		b.items = b.items[len(b.items)-b.limit:]
	}
}

func (b *eventBuffer) list() []event {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]event, len(b.items))
	copy(out, b.items)
	return out
}

type hub struct {
	mu      sync.Mutex
	clients map[*websocket.Conn]struct{}
	last    []byte
	events  *eventBuffer
}

func newHub(events *eventBuffer) *hub {
	return &hub{clients: make(map[*websocket.Conn]struct{}), events: events}
}

func (h *hub) add(conn *websocket.Conn) {
	h.mu.Lock()
	h.clients[conn] = struct{}{}
	last := h.last
	h.mu.Unlock()
	if len(last) > 0 {
		_ = conn.WriteMessage(websocket.TextMessage, last)
	}
	if h.events != nil {
		payload, _ := json.Marshal(h.events.list())
		_ = conn.WriteMessage(websocket.TextMessage, wrapMessage("events", payload))
	}
}

func (h *hub) remove(conn *websocket.Conn) {
	h.mu.Lock()
	delete(h.clients, conn)
	h.mu.Unlock()
	_ = conn.Close()
}

func (h *hub) broadcast(payload []byte) {
	h.mu.Lock()
	h.last = payload
	for conn := range h.clients {
		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			delete(h.clients, conn)
			_ = conn.Close()
		}
	}
	h.mu.Unlock()
}

func (h *hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func main() {
	var (
		port       = flag.String("port", ":8090", "listen address")
		webRoot    = flag.String("web-root", "./web/frontend/dist", "frontend build directory")
		masterHTTP = flag.String("master-http", "http://localhost:8081", "master http address")
	)
	flag.Parse()

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	events := newEventBuffer(40)
	h := newHub(events)
	client := &http.Client{Timeout: 3 * time.Second}

	go pollStatus(*masterHTTP, h, events, client)

	mux := http.NewServeMux()
	mux.Handle("/v1/status", statusProxy(*masterHTTP, client))
	mux.Handle("/v1/nodes", nodesProxy(*masterHTTP, client))
	mux.HandleFunc("/v1/events", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"events": events.list()})
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		h.add(conn)
		go func() {
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					h.remove(conn)
					return
				}
			}
		}()
	})
	mux.Handle("/", http.FileServer(http.Dir(*webRoot)))

	log.Printf("web backend listening on %s (master: %s)", *port, *masterHTTP)
	if err := http.ListenAndServe(*port, logRequest(mux)); err != nil {
		log.Fatal(err)
	}
}

func pollStatus(master string, h *hub, events *eventBuffer, client *http.Client) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var prevStatus statusPayload
	var prevNodes map[string]nodeInfo

	for range ticker.C {
		data, err := fetchStatus(master, client)
		if err != nil {
			continue
		}
		var current statusPayload
		if err := json.Unmarshal(data, &current); err != nil {
			continue
		}
		nodes, err := fetchNodes(master, client)
		if err == nil {
			emitNodeEvents(prevNodes, nodes, events)
			prevNodes = nodes
		}
		emitStatusEvents(prevStatus, current, events)
		prevStatus = current
		h.broadcast(wrapMessage("status", data))
	}
}

func fetchStatus(master string, client *http.Client) ([]byte, error) {
	resp, err := client.Get(strings.TrimRight(master, "/") + "/v1/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, io.ErrUnexpectedEOF
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var payload statusPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	return json.Marshal(payload)
}

func statusProxy(master string, client *http.Client) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := strings.TrimRight(master, "/") + "/v1/status"
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "master unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})
}

func nodesProxy(master string, client *http.Client) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		target := strings.TrimRight(master, "/") + "/v1/nodes"
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "master unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})
}

func logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, time.Since(start))
	})
}

func fetchNodes(master string, client *http.Client) (map[string]nodeInfo, error) {
	resp, err := client.Get(strings.TrimRight(master, "/") + "/v1/nodes")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, io.ErrUnexpectedEOF
	}
	var payload struct {
		Nodes []nodeInfo `json:"nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	out := make(map[string]nodeInfo, len(payload.Nodes))
	for _, n := range payload.Nodes {
		out[n.NodeID] = n
	}
	return out, nil
}

func emitStatusEvents(prev, current statusPayload, events *eventBuffer) {
	if events == nil {
		return
	}
	if prev == nil {
		return
	}
	compareField(prev, current, "active_nodes", "Cluster active nodes", events)
	compareField(prev, current, "dead_nodes", "Cluster dead nodes", events)
	compareField(prev, current, "total_files", "Total files", events)
	compareField(prev, current, "total_chunks", "Total chunks", events)
}

func compareField(prev, current statusPayload, key, label string, events *eventBuffer) {
	prevVal, okPrev := prev[key]
	curVal, okCur := current[key]
	if !okPrev || !okCur {
		return
	}
	prevFloat, ok1 := prevVal.(float64)
	curFloat, ok2 := curVal.(float64)
	if !ok1 || !ok2 || prevFloat == curFloat {
		return
	}
	events.add(event{
		Timestamp: time.Now().Unix(),
		Level:     "info",
		Kind:      "metric",
		Message:   label + " changed to " + formatNumber(curFloat),
	})
}

func emitNodeEvents(prev, current map[string]nodeInfo, events *eventBuffer) {
	if events == nil {
		return
	}
	if prev == nil {
		return
	}
	for id, node := range current {
		old, ok := prev[id]
		if !ok {
			events.add(event{
				Timestamp: time.Now().Unix(),
				Level:     "info",
				Kind:      "node",
				Message:   "Node registered: " + id,
			})
			continue
		}
		if old.Status != node.Status {
			events.add(event{
				Timestamp: time.Now().Unix(),
				Level:     "info",
				Kind:      "node",
				Message:   "Node " + id + " status: " + old.Status + " -> " + node.Status,
			})
		}
	}
	for id := range prev {
		if _, ok := current[id]; !ok {
			events.add(event{
				Timestamp: time.Now().Unix(),
				Level:     "warn",
				Kind:      "node",
				Message:   "Node removed: " + id,
			})
		}
	}
}

func wrapMessage(kind string, payload []byte) []byte {
	msg := map[string]json.RawMessage{
		"type":    json.RawMessage(`"` + kind + `"`),
		"payload": payload,
	}
	out, _ := json.Marshal(msg)
	return out
}

func formatNumber(value float64) string {
	if value == float64(int64(value)) {
		return fmtInt64(int64(value))
	}
	return strings.TrimRight(strings.TrimRight(formatFloat(value), "0"), ".")
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'f', 2, 64)
}

func fmtInt64(value int64) string {
	return strconv.FormatInt(value, 10)
}
