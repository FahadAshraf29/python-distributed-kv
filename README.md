# Distributed Key-Value Store (Coordinator + Workers)

A small, educational distributed systems project written in **Python** that demonstrates:

- TCP socket programming
- An event loop using `selectors`
- A **two‑phase commit (2PC)** workflow for replicated writes
- A simple line‑delimited JSON protocol (NDJSON)

This project is intentionally lightweight (no external dependencies) and designed to be easy to read, run, and extend.

---

## What this project does

You run:

- **Workers**: each worker maintains its own local dictionary (`db`) and participates in 2PC.
- **Coordinator**: accepts client requests and fans out writes to all workers.

Supported operations:

### `GET`
The coordinator forwards a `GET` request to a randomly selected worker and returns the worker’s response.

- This is **fast**.
- Reads are **eventually consistent** if you have multiple workers (depending on which worker you hit).

### `SET` (replicated write)
The coordinator performs a two‑phase commit across **all** workers:

1. **QUERY (prepare phase)**  
   Coordinator asks each worker: “Can you lock key `K` for transaction `txid`?”

2. If **all** workers reply OK → **COMMIT phase**  
   Coordinator instructs all workers to apply the write and release the lock.

3. If **any** worker refuses or times out → **ABORT**  
   Coordinator tells any worker that did lock the key to release it.

This is a classic distributed systems pattern: the coordinator ensures that either **all workers** apply a write, or **none** do.

---

## Protocol (NDJSON over TCP)

Each TCP message is exactly **one JSON object per line**.

Examples:

```json
{"type":"GET","key":"player1"}
{"type":"SET","key":"player9","value":"Kaka"}
```

Coordinator responses:

- `GET-RESPONSE`: `{ "type": "GET-RESPONSE", "key": "...", "value": ... }`
- `SET-RESPONSE`: `{ "type": "SET-RESPONSE", "success": true/false, "txid": "..." }`

Worker internal messages include:
- `PING` / `PONG`
- `QUERY` / `QUERY-REPLY`
- `COMMIT` / `COMMIT-REPLY`
- `ABORT` / `ABORT-REPLY`
- `STATS` / `STATS-REPLY`

---

## Project structure

```
.
├── src/
│   ├── coordinator.py
│   └── worker.py
├── scripts/
│   └── client_cli.py
├── docs/
│   └── PROTOCOL.md
├── docker-compose.yml
├── README.md
└── LICENSE
```

---

## Run locally (recommended first)

### 1) Start two workers (separate terminals)

Terminal A:
```bash
python src/worker.py --port 9101
```

Terminal B:
```bash
python src/worker.py --port 9102
```

### 2) Start the coordinator

Terminal C:
```bash
python src/coordinator.py --port 9000 --worker 127.0.0.1:9101 --worker 127.0.0.1:9102
```

### 3) Use the CLI client

```bash
python scripts/client_cli.py --host 127.0.0.1 --port 9000 get player1
python scripts/client_cli.py --host 127.0.0.1 --port 9000 set player9 "Kaka"
python scripts/client_cli.py --host 127.0.0.1 --port 9000 get player9
```

---

## Run with Docker Compose (one command)

If you have Docker installed:

```bash
docker compose up --build
```

Then in another terminal:

```bash
python scripts/client_cli.py --host 127.0.0.1 --port 9000 get player1
```

---

## Design notes

### Why NDJSON?
Line‑delimited JSON is simple and debugging‑friendly. You can even talk to the coordinator with `nc`:

```bash
echo '{"type":"GET","key":"player1"}' | nc 127.0.0.1 9000
```

### Locks + 2PC
Workers keep an in‑memory lock table:

- `locks[key] = txid`

A worker will only allow a `COMMIT` if the same `txid` holds the lock for that key.

### Fault handling (intentionally minimal)
This project includes basic timeouts. It does **not** implement:
- durable logs
- leader election
- crash recovery
- network partitions

Those are great next steps if you want to extend it.

---

## Suggested extensions (if you want to make it more impressive)

- Add **durable write‑ahead logging** on the workers
- Add a **coordinator retry** strategy
- Support a `DELETE` operation
- Add a `/health` and `/stats` endpoint style request
- Add integration tests that spin up multiple workers

---

## License

MIT — see `LICENSE`.
