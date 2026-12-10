# AnomalyBuster — Log Anomaly Detection

**Hybrid machine learning and rule-based log anomaly detection platform with real-time Server-Sent Events (SSE) streaming.**

AnomalyBuster ingests application, web server, JSON, CSV, HDFS, and BGL-format logs, scores them using a TF-IDF + Isolation Forest model combined with a deterministic & windowed rule engine, and streams results to a React dashboard in under a second.

---

## Architecture Overview

```text
Live Sources (HTTP POST /stream/ingest, POST /ingest, File Tailer)
       │
       ▼
StreamEngine (backend/streaming/engine.py)
  ├─ Micro-batching collector (up to 50 ms or 64 lines)
  ├─ Multi-format parser (backend/parser/log_parser.py, unique live-{seq} IDs)
  ├─ Preprocessing + TF-IDF + IsolationForest (run in asyncio.to_thread; mtime hot-reload)
  ├─ Rules-only fallback when no trained .pkl model is present
  ├─ Sliding 50-log context window for windowed rules
  ├─ Bounded ring buffer (collections.deque, STREAM_BUFFER_SIZE, default 5000)
  └─ Incremental running counters & per-minute time-series buckets
       │
       ▼
StreamBroker (backend/streaming/broker.py)
  ├─ Per-client bounded asyncio.Queue(maxsize=1000) with drop-oldest overflow
  └─ Last-Event-ID replay from ring buffer
       │
       ▼  GET /stream/logs (SSE: text/event-stream)
Frontend (React 18 + Vite + TypeScript + Tailwind + shadcn/ui)
  ├─ useLogStream hook (250 ms batched flushes, 2000-entry cap, jittered backoff,
  │                     pause/resume buffering, /logs polling fallback after 3 failures)
  └─ Live Stream tab + live-updating Dashboard, Threat Alerts, Raw Data Explorer, ML Features
```

### Why Server-Sent Events (SSE)?

Log delivery from the backend to the dashboard is unidirectional (server → browser), while log ingestion and source control use standard HTTP endpoints. SSE over `StreamingResponse` (`text/event-stream`) works natively in browsers via `EventSource`, supports `Last-Event-ID` resume out of the box, requires zero extra WebSocket dependencies, and streams cleanly through standard HTTP tooling.

---

## Features

- **Real-Time Live Stream (`Live Stream` tab)**:
  - Sub-second log scoring and delivery via `GET /stream/logs`.
  - Virtualized/windowed feed supporting high-throughput bursts, level filters, anomaly-only toggle, text search, Pause/Resume with buffered new-event badge, auto-scroll with "Jump to latest", and inline test-line injection (`POST /stream/ingest`).
  - Throttled `sonner` toast notifications (max 1 per 5 s) for high-confidence anomalies.
  - Automatic reconnection with exponential backoff + jitter and graceful fallback to `/logs` polling after 3 consecutive SSE failures (automatically promoting back to SSE when the backend recovers).
- **Multi-Format Parser**: Supports JSON, CSV, Apache/Nginx access logs, Blue Gene/L (BGL), HDFS/application timestamped logs, and plain text. File-path reading in `parse_logs()` is opt-in (`allow_file=False` by default) and disabled on all API routes.
- **Hybrid ML + Rule Engine**:
  - TF-IDF (`5,000` max features, `(1, 2)` n-grams) + `IsolationForest` (`150` estimators, `contamination=0.15`), hot-reloaded automatically when `.pkl` file mtimes change.
  - Deterministic & windowed rules (`backend/rules/rule_engine.py`): critical errors, login failures, repeated login failures (windowed), brute force patterns, database connection failures, unauthorized access, suspicious internal IPs / attack patterns, and unusual request frequency.
- **Dataset Management & Evaluation**: Split `datasets/train/` into a 20% `datasets/test/` holdout, train models, evaluate ML-only vs. hybrid predictions (`silver` labels or `datasets/labeled_eval.csv` gold labels when supplied), and analyze test datasets from the **Import Data** tab.

---

## Setup & Running

### Prerequisites

- **Python 3.10+** (tested on Python 3.13)
- **Node.js 18+** with **pnpm** (`corepack enable` or `corepack pnpm`)

### 1. Environment Variables (Optional)

Copy `.env.example` to `.env` and adjust as needed:

| Variable | Default | Description |
| --- | --- | --- |
| `CORS_ORIGINS` | `http://localhost:8080,http://127.0.0.1:8080` | Comma-separated allowed CORS origins |
| `STREAM_BUFFER_SIZE` | `5000` | Maximum scored entries retained in `StreamEngine` ring buffer |
| `LOG_WATCH_DIR` | *(empty / disabled)* | Allowlisted directory for `POST`/`DELETE /stream/sources` file tailing |
| `VITE_API_URL` | `http://localhost:8000` | Backend base URL used by the frontend |

### 2. Backend Setup

```bash
pip install -r backend/requirements.txt
# Optional: train model explicitly (otherwise server lifespan auto-trains if datasets/train exists)
python backend/train.py
# Start API server on port 8000
python -m uvicorn backend.api.server:app --host 0.0.0.0 --port 8000
```

### 3. Frontend Setup

```bash
pnpm install
pnpm dev
```

- **Frontend**: http://localhost:8080
- **Backend API**: http://localhost:8000
- **Swagger Docs**: http://localhost:8000/docs

### 4. Running the Stream Simulator

Replay lines from `datasets/train/*` while periodically injecting known-bad lines (login failures, DB connection refused, SQL injection):

```bash
# Stream to POST /stream/ingest at 50 lines/sec
python backend/tools/simulate_stream.py --rate 50

# Or append lines to a watched file inside LOG_WATCH_DIR
python backend/tools/simulate_stream.py --rate 25 --file /path/to/watched/live.log
```

### 5. Docker Live-Log Demo

Run a small HTTP service in Docker that emits healthy events and periodic database
connection errors to a shared log file. The API tails that file, scores each new
line, and streams detections to the dashboard.

1. Start the backend with the demo log directory allowlisted:

   ```bash
   mkdir -p demo/logs
   LOG_WATCH_DIR="$PWD/demo/logs" python3 -m uvicorn backend.api.server:app --host 127.0.0.1 --port 8000
   ```

2. Start the frontend in another terminal:

   ```bash
   pnpm dev
   ```

3. Start the demo workload:

   ```bash
   docker compose -f demo/compose.yaml up --build -d
   ```

4. Tell the backend to tail the mounted log file:

   ```bash
   curl -X POST http://localhost:8000/stream/sources \
     -H 'Content-Type: application/json' \
     -d '{"path":"demo-app.log"}'
   ```

5. Open the **Live Stream** tab. Healthy events arrive every two seconds and a
   database connection error is generated periodically. Trigger one immediately
   with `curl -i http://localhost:8088/trigger-error`; it returns HTTP 500 and
   should appear as an anomaly detected by the database-failure rule. The
   service's health endpoint is `http://localhost:8088/health`.

The container writes to `demo/logs/demo-app.log` through a bind mount, so no
Docker socket access or privileged container is needed. Stop the workload with
`docker compose -f demo/compose.yaml down`.

---

## API Endpoints

### Streaming Endpoints

| Method & Path | Description |
| --- | --- |
| `GET /stream/logs` | SSE stream (`text/event-stream`) emitting `log` (with `id: <seq>`), `stats` (every 2 s, including `dropped` & `lines_per_sec`), and `heartbeat` (every 15 s). Query params: `min_level`, `only_anomalies`, `last_event_id`. Supports `Last-Event-ID` header replay. |
| `POST /stream/ingest` | Ingest `{"lines": string[]}` (max 1,000 lines / 1 MB per request). Returns `{"accepted": int, "anomalies": int}`. |
| `GET /stream/status` | Returns `{connected_clients, buffer_size, buffer_capacity, lines_per_sec, dropped, model_loaded, mode, sources}`. |
| `POST /stream/sources` | Start polling file tailer (`{"path": "..."}`) strictly within `LOG_WATCH_DIR` (rejects traversal/symlink escapes). |
| `DELETE /stream/sources` | Stop an active file tailer (`?path=...` or `{"path": "..."}`). |

### Core & Dataset Endpoints

| Method & Path | Description |
| --- | --- |
| `POST /analyze-log` | Analyze a single message (`{"message": "..."}`) and return prediction, confidence, and source. |
| `POST /ingest` | Batch ingest (`{"content": "..."}`); appends to `StreamEngine` by default, or replaces buffer when `?replace=true`. |
| `GET /logs` | Retrieve scored entries currently in the `StreamEngine` ring buffer. |
| `GET /stats` | Incremental summary counts (`total_logs`, `anomaly_count`, `normal_count`, `anomaly_percentage`, `lines_per_sec`). |
| `GET /features` | Per-minute feature buckets (`errorCount`, `warnCount`, `uniqueTemplates`, `eventFrequency`, `stdDeviation`, and measured `avgResponseTime` only when `ms` timings appear in logs). |
| `GET /recent-anomalies` | Per-minute anomaly/error buckets for dashboard charts. |
| `GET /datasets` | List available test dataset files under `datasets/test/`. |
| `POST /datasets/split` | Create deterministic train/test split from `datasets/train/`. |
| `POST /datasets/train` | Train TF-IDF + Isolation Forest on `datasets/train/` and hot-reload the streaming model. |
| `POST /datasets/evaluate` | Evaluate ML-only and hybrid predictions on `datasets/test/`. |
| `POST /datasets/analyze` | Score selected `datasets/test/` files and load them into the engine buffer. |

---

## Testing

```bash
# Backend unit & streaming integration tests
python -m pytest -v

# Frontend lint, unit tests, and production build
pnpm lint
pnpm test
pnpm build
```
