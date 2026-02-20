#!/usr/bin/env python3
"""
Coordinator (front-end) for a tiny distributed key-value store.

- Accepts client TCP connections that send one JSON message per line (NDJSON).
- Implements:
  - GET: route to a worker and return response
  - SET: two-phase commit (QUERY -> COMMIT/ABORT) across all workers
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import selectors
import socket
import time
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


# ----------------------------- Protocol helpers -----------------------------

def json_send(sock: socket.socket, msg: dict) -> None:
    data = (json.dumps(msg, separators=(",", ":")) + "\n").encode("utf-8")
    sock.sendall(data)

def json_recv_line(buffer: bytearray, data: bytes) -> List[dict]:
    """Accumulate bytes into buffer and return any complete JSON objects (newline delimited)."""
    buffer.extend(data)
    out: List[dict] = []
    while True:
        nl = buffer.find(b"\n")
        if nl < 0:
            break
        line = buffer[:nl].decode("utf-8", errors="replace").strip()
        del buffer[:nl+1]
        if not line:
            continue
        out.append(json.loads(line))
    return out


@dataclass
class WorkerConn:
    addr: Tuple[str, int]
    sock: socket.socket
    buf: bytearray


# ----------------------------- Coordinator core -----------------------------

class Coordinator:
    def __init__(self, listen_host: str, listen_port: int, workers: List[Tuple[str, int]],
                 worker_timeout_s: float = 2.0, log_level: str = "INFO") -> None:
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.worker_timeout_s = worker_timeout_s

        self.log = logging.getLogger("coordinator")
        self.log.setLevel(getattr(logging, log_level.upper(), logging.INFO))

        self.sel = selectors.DefaultSelector()
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        self.client_buffers: Dict[socket.socket, bytearray] = {}
        self.client_addrs: Dict[socket.socket, Tuple[str, int]] = {}

        self.workers: List[WorkerConn] = []
        self._connect_workers(workers)

    def _connect_workers(self, workers: List[Tuple[str, int]]) -> None:
        for host, port in workers:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(self.worker_timeout_s)
            self.log.info("Connecting to worker %s:%d", host, port)
            s.connect((host, port))
            # switch to blocking for simplicity of request/response
            s.settimeout(self.worker_timeout_s)
            self.workers.append(WorkerConn(addr=(host, port), sock=s, buf=bytearray()))
            # sanity ping
            json_send(s, {"type": "PING"})
            pong = self._recv_one(s)
            if not pong or pong.get("type") != "PONG":
                raise RuntimeError(f"Worker {host}:{port} did not respond to PING properly")
        if not self.workers:
            raise RuntimeError("At least one worker is required")

    def _recv_one(self, sock: socket.socket) -> Optional[dict]:
        """Receive one JSON line from a socket (blocking, with timeout)."""
        buf = bytearray()
        deadline = time.time() + self.worker_timeout_s
        while time.time() < deadline:
            try:
                chunk = sock.recv(4096)
                if not chunk:
                    return None
                msgs = json_recv_line(buf, chunk)
                if msgs:
                    return msgs[0]
            except socket.timeout:
                continue
        return None

    def serve_forever(self) -> None:
        self.server.bind((self.listen_host, self.listen_port))
        self.server.listen()
        self.server.setblocking(False)
        self.sel.register(self.server, selectors.EVENT_READ, data="server")

        self.log.info("Coordinator listening on %s:%d", self.listen_host or "0.0.0.0", self.listen_port)
        self.log.info("Workers: %s", ", ".join([f"{h}:{p}" for (h,p) in [w.addr for w in self.workers]]))

        try:
            while True:
                for key, _mask in self.sel.select(timeout=1.0):
                    if key.data == "server":
                        self._accept_client()
                    else:
                        self._read_client(key.fileobj)  # type: ignore[arg-type]
        except KeyboardInterrupt:
            self.log.info("Shutting down…")
        finally:
            self._close_all()

    def _accept_client(self) -> None:
        conn, addr = self.server.accept()
        conn.setblocking(False)
        self.client_buffers[conn] = bytearray()
        self.client_addrs[conn] = addr
        self.sel.register(conn, selectors.EVENT_READ, data="client")
        self.log.info("Client connected: %s:%d", addr[0], addr[1])

    def _close_client(self, conn: socket.socket) -> None:
        try:
            self.sel.unregister(conn)
        except Exception:
            pass
        self.client_buffers.pop(conn, None)
        self.client_addrs.pop(conn, None)
        try:
            conn.close()
        except Exception:
            pass

    def _read_client(self, conn: socket.socket) -> None:
        try:
            chunk = conn.recv(4096)
            if not chunk:
                self.log.info("Client disconnected: %s", self.client_addrs.get(conn))
                self._close_client(conn)
                return
            buf = self.client_buffers[conn]
            msgs = json_recv_line(buf, chunk)
            for msg in msgs:
                resp = self._handle_client_msg(msg)
                json_send(conn, resp)
        except json.JSONDecodeError:
            json_send(conn, {"type": "ERROR", "message": "Invalid JSON. Expect one JSON object per line."})
        except Exception as e:
            self.log.exception("Client error: %s", e)
            try:
                json_send(conn, {"type": "ERROR", "message": str(e)})
            except Exception:
                pass
            self._close_client(conn)

    def _handle_client_msg(self, msg: dict) -> dict:
        mtype = msg.get("type")
        if mtype == "GET":
            key = msg.get("key")
            if not isinstance(key, str):
                return {"type": "GET-RESPONSE", "key": key, "value": None, "error": "key must be a string"}
            worker = random.choice(self.workers)
            json_send(worker.sock, {"type": "GET", "key": key})
            ans = self._recv_one(worker.sock)
            if not ans:
                return {"type": "GET-RESPONSE", "key": key, "value": None, "error": "worker timeout"}
            return ans

        if mtype == "SET":
            key = msg.get("key")
            value = msg.get("value")
            if not isinstance(key, str):
                return {"type": "SET-RESPONSE", "success": False, "error": "key must be a string"}
            txid = uuid.uuid4().hex
            # Phase 1: QUERY (prepare)
            ok_workers: List[WorkerConn] = []
            for w in self.workers:
                json_send(w.sock, {"type": "QUERY", "txid": txid, "key": key, "value": value})
            for w in self.workers:
                ans = self._recv_one(w.sock)
                if not ans or ans.get("type") != "QUERY-REPLY":
                    self.log.warning("Worker %s did not reply to QUERY", w.addr)
                    continue
                if ans.get("ok") is True:
                    ok_workers.append(w)

            if len(ok_workers) != len(self.workers):
                # abort
                for w in ok_workers:
                    json_send(w.sock, {"type": "ABORT", "txid": txid, "key": key})
                    _ = self._recv_one(w.sock)
                return {"type": "SET-RESPONSE", "success": False, "txid": txid, "error": "prepare failed"}

            # Phase 2: COMMIT
            for w in self.workers:
                json_send(w.sock, {"type": "COMMIT", "txid": txid, "key": key, "value": value})
            for w in self.workers:
                _ = self._recv_one(w.sock)  # best-effort ack
            return {"type": "SET-RESPONSE", "success": True, "txid": txid}

        if mtype == "PING":
            return {"type": "PONG"}

        return {"type": "ERROR", "message": f"Unknown type: {mtype}. Supported: GET, SET, PING"}

    def _close_all(self) -> None:
        try:
            self.sel.close()
        except Exception:
            pass
        try:
            self.server.close()
        except Exception:
            pass
        for c in list(self.client_buffers.keys()):
            self._close_client(c)
        for w in self.workers:
            try:
                w.sock.close()
            except Exception:
                pass


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Coordinator for a tiny distributed key-value store (2PC).")
    p.add_argument("--host", default="", help="Listen address (default: all interfaces)")
    p.add_argument("--port", type=int, required=True, help="Listen port")
    p.add_argument("--worker", action="append", required=True,
                  help="Worker address host:port (can be provided multiple times)")
    p.add_argument("--worker-timeout", type=float, default=2.0, help="Worker socket timeout seconds")
    p.add_argument("--log-level", default="INFO", help="Logging level (DEBUG, INFO, WARNING)")
    return p.parse_args()

def main() -> None:
    args = parse_args()
    workers: List[Tuple[str,int]] = []
    for w in args.worker:
        host, port_s = w.split(":")
        workers.append((host, int(port_s)))
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    Coordinator(args.host, args.port, workers, args.worker_timeout, args.log_level).serve_forever()

if __name__ == "__main__":
    main()
