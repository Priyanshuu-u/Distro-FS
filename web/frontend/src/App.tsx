import React, { useEffect, useMemo, useRef, useState } from "react";

type Status = {
  active_nodes: number;
  dead_nodes: number;
  total_files: number;
  total_chunks: number;
  used_space: number;
  total_space: number;
};

type NodeInfo = {
  node_id: string;
  address: string;
  node_type: string;
  status: string;
  total_space: number;
  used_space: number;
  last_heartbeat_unix: number;
};

type EventItem = {
  ts: number;
  level: string;
  kind: string;
  message: string;
};

const HISTORY_LIMIT = 24;

export function App() {
  const [status, setStatus] = useState<Status | null>(null);
  const [nodes, setNodes] = useState<NodeInfo[]>([]);
  const [events, setEvents] = useState<EventItem[]>([]);
  const [error, setError] = useState<string>("");
  const [wsState, setWsState] = useState<"connecting" | "open" | "closed">(
    "connecting"
  );
  const wsRef = useRef<WebSocket | null>(null);
  const [usedHistory, setUsedHistory] = useState<number[]>([]);
  const [fileHistory, setFileHistory] = useState<number[]>([]);
  const [chunkHistory, setChunkHistory] = useState<number[]>([]);

  const wsUrl = useMemo(() => {
    const protocol = window.location.protocol === "https:" ? "wss" : "ws";
    return `${protocol}://${window.location.host}/ws`;
  }, []);

  const applyStatus = (data: Status) => {
    setStatus(data);
    setUsedHistory((prev) => pushHistory(prev, data.used_space));
    setFileHistory((prev) => pushHistory(prev, data.total_files));
    setChunkHistory((prev) => pushHistory(prev, data.total_chunks));
  };

  useEffect(() => {
    let cancelled = false;
    const fetchStatus = async () => {
      try {
        const res = await fetch("/v1/status");
        if (!res.ok) {
          throw new Error(`status ${res.status}`);
        }
        const data = (await res.json()) as Status;
        if (!cancelled) {
          applyStatus(data);
          setError("");
        }
      } catch (e) {
        if (!cancelled) {
          setError(String(e));
        }
      }
    };

    const fetchNodes = async () => {
      try {
        const res = await fetch("/v1/nodes");
        if (!res.ok) {
          return;
        }
        const data = (await res.json()) as { nodes: NodeInfo[] };
        if (!cancelled) {
          setNodes(data.nodes ?? []);
        }
      } catch {
        // ignore
      }
    };

    const fetchEvents = async () => {
      try {
        const res = await fetch("/v1/events");
        if (!res.ok) {
          return;
        }
        const data = (await res.json()) as { events: EventItem[] };
        if (!cancelled) {
          setEvents(data.events ?? []);
        }
      } catch {
        // ignore
      }
    };

    fetchStatus();
    fetchNodes();
    fetchEvents();
    const interval = setInterval(() => {
      if (wsState !== "open") {
        fetchStatus();
        fetchNodes();
        fetchEvents();
      }
    }, 4000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [wsState]);

  useEffect(() => {
    let cancelled = false;
    let reconnectTimer: number | null = null;

    const connect = () => {
      if (cancelled) return;
      setWsState("connecting");
      const ws = new WebSocket(wsUrl);
      wsRef.current = ws;

      ws.onopen = () => {
        if (cancelled) return;
        setWsState("open");
        setError("");
      };
      ws.onmessage = (event) => {
        if (cancelled) return;
        try {
          const message = JSON.parse(event.data) as any;
          if (message?.type === "status") {
            applyStatus(message.payload as Status);
            return;
          }
          if (message?.type === "events") {
            setEvents(message.payload as EventItem[]);
            return;
          }
          if (message?.type === "event") {
            setEvents((prev) =>
              pushEvents(prev, message.payload as EventItem)
            );
            return;
          }
          if (typeof message?.active_nodes === "number") {
            applyStatus(message as Status);
          }
        } catch (e) {
          setError(String(e));
        }
      };
      ws.onerror = () => {
        if (cancelled) return;
        setWsState("closed");
      };
      ws.onclose = () => {
        if (cancelled) return;
        setWsState("closed");
        if (reconnectTimer) {
          window.clearTimeout(reconnectTimer);
        }
        reconnectTimer = window.setTimeout(connect, 1500);
      };
    };

    connect();
    return () => {
      cancelled = true;
      if (reconnectTimer) {
        window.clearTimeout(reconnectTimer);
      }
      wsRef.current?.close();
    };
  }, [wsUrl]);

  return (
    <main className="shell">
      <header className="title">
        <div>
          <h1>DistroFS Cluster</h1>
          <p className="subtitle">Real-time status stream</p>
        </div>
        <span className={`badge ${wsState}`}>
          {wsState === "open" ? "Live" : wsState === "connecting" ? "Syncing" : "Offline"}
        </span>
      </header>
      {error && <p className="error">{error}</p>}
      {!status && !error && <p>Loading status...</p>}
      {status && (
        <>
          <section className="grid">
            <article>
              <h2>Nodes</h2>
              <p>Active: {status.active_nodes}</p>
              <p>Dead: {status.dead_nodes}</p>
              <Sparkline values={fileHistory} label="Files trend" />
            </article>
            <article>
              <h2>Data</h2>
              <p>Files: {status.total_files}</p>
              <p>Chunks: {status.total_chunks}</p>
              <Sparkline values={chunkHistory} label="Chunks trend" />
            </article>
            <article>
              <h2>Space</h2>
              <p>Used: {status.used_space}</p>
              <p>Total: {status.total_space}</p>
              <Sparkline values={usedHistory} label="Used space trend" />
            </article>
          </section>

          <section className="panel">
            <div className="panel-header">
              <h2>Workers</h2>
              <span className="muted">{nodes.length} registered</span>
            </div>
            <div className="table">
              <div className="row header">
                <span>ID</span>
                <span>Address</span>
                <span>Status</span>
                <span>Used</span>
                <span>Last heartbeat</span>
              </div>
              {nodes.map((node) => (
                <div className="row" key={node.node_id}>
                  <span>{node.node_id}</span>
                  <span className="muted">{node.address}</span>
                  <span className={`status ${node.status}`}>{node.status}</span>
                  <span>
                    {node.used_space} / {node.total_space}
                  </span>
                  <span className="muted">
                    {formatHeartbeat(node.last_heartbeat_unix)}
                  </span>
                </div>
              ))}
              {nodes.length === 0 && <p className="muted">No nodes yet.</p>}
            </div>
          </section>

          <section className="panel">
            <div className="panel-header">
              <h2>Event Stream</h2>
              <span className="muted">Last {events.length} events</span>
            </div>
            <ul className="events">
              {events.slice().reverse().map((ev, idx) => (
                <li key={`${ev.ts}-${idx}`} className={`event ${ev.level}`}>
                  <span className="event-time">{formatTime(ev.ts)}</span>
                  <span className="event-kind">{ev.kind}</span>
                  <span className="event-msg">{ev.message}</span>
                </li>
              ))}
              {events.length === 0 && <p className="muted">No events yet.</p>}
            </ul>
          </section>
        </>
      )}
    </main>
  );
}

function pushHistory(list: number[], value: number): number[] {
  const next = [...list, value];
  if (next.length > HISTORY_LIMIT) {
    return next.slice(next.length - HISTORY_LIMIT);
  }
  return next;
}

function pushEvents(list: EventItem[], item: EventItem): EventItem[] {
  const next = [...list, item];
  if (next.length > 50) {
    return next.slice(next.length - 50);
  }
  return next;
}

function Sparkline({ values, label }: { values: number[]; label: string }) {
  const width = 160;
  const height = 44;
  if (values.length < 2) {
    return <div className="sparkline empty">{label}</div>;
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const range = max - min || 1;
  const step = width / (values.length - 1);
  const points = values
    .map((v, i) => {
      const x = i * step;
      const y = height - ((v - min) / range) * height;
      return `${x},${y}`;
    })
    .join(" ");
  return (
    <div className="sparkline">
      <svg viewBox={`0 0 ${width} ${height}`} aria-label={label}>
        <polyline
          fill="none"
          stroke="var(--accent)"
          strokeWidth="2"
          points={points}
        />
      </svg>
      <span className="sparkline-label">{label}</span>
    </div>
  );
}

function formatHeartbeat(ts: number) {
  if (!ts) return "n/a";
  const delta = Math.max(0, Math.floor(Date.now() / 1000 - ts));
  if (delta < 5) return "just now";
  if (delta < 60) return `${delta}s ago`;
  const mins = Math.floor(delta / 60);
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  return `${hours}h ago`;
}

function formatTime(ts: number) {
  if (!ts) return "";
  const date = new Date(ts * 1000);
  return date.toLocaleTimeString();
}
