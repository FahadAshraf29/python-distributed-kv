#!/usr/bin/env python3
"""
Worker node for a tiny distributed key-value store.

Implements a minimal two-phase commit participant:
- QUERY: lock key for txid if not already locked by a different tx
- COMMIT: apply write if lock is held, then unlock
- ABORT: unlock if lock is held
- GET: read from local DB (eventual consistency model across workers)
"""

from __future__ import annotations

import argparse
import json
import logging
import selectors
import socket
import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple, Any


def json_send(sock: socket.socket, msg: dict) -> None:
    data = (json.dumps(msg, separators=(",", ":")) + "\n").encode("utf-8")
    sock.sendall(data)

def json_recv_line(buffer: bytearray, data: bytes) -> List[dict]:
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
class ClientState:
    sock: socket.socket
    addr: Tuple[str, int]
    buf: bytearray


class Worker:
    def __init__(self, host: str, port: int, log_level: str = "INFO") -> None:
        self.host = host
        self.port = port
        self.log = logging.getLogger(f"worker:{port}")
        self.log.setLevel(getattr(logging, log_level.upper(), logging.INFO))

        self.sel = selectors.DefaultSelector()
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((self.host, self.port))
        self.server.listen()
        self.server.setblocking(False)
        self.sel.register(self.server, selectors.EVENT_READ, data="server")

        self.clients: Dict[socket.socket, ClientState] = {}

        # Local store and lock table
        self.db: Dict[str, Any] = {
            "player1": "Ibrahimovich",
            "player2": "Rafael Leao",
            "player3": "Neymar",
            "player4": "Messi",
        }
        # key -> txid
        self.locks: Dict[str, str] = {}

        # basic metrics
        self.start_time = time.time()
        self.requests = 0

    def serve_forever(self) -> None:
        self.log.info("Worker listening on %s:%d", self.host or "0.0.0.0", self.port)
        try:
            while True:
                for key, _mask in self.sel.select(timeout=1.0):
                    if key.data == "server":
                        self._accept()
                    else:
                        self._read(key.fileobj)  # type: ignore[arg-type]
        except KeyboardInterrupt:
            self.log.info("Shutting down…")
        finally:
            self._close_all()

    def _accept(self) -> None:
        conn, addr = self.server.accept()
        conn.setblocking(False)
        st = ClientState(sock=conn, addr=addr, buf=bytearray())
        self.clients[conn] = st
        self.sel.register(conn, selectors.EVENT_READ, data="client")
        self.log.debug("Client connected: %s:%d", addr[0], addr[1])

    def _close_client(self, conn: socket.socket) -> None:
        try:
            self.sel.unregister(conn)
        except Exception:
            pass
        self.clients.pop(conn, None)
        try:
            conn.close()
        except Exception:
            pass

    def _read(self, conn: socket.socket) -> None:
        st = self.clients.get(conn)
        if not st:
            return
        try:
            chunk = conn.recv(4096)
            if not chunk:
                self._close_client(conn)
                return
            msgs = json_recv_line(st.buf, chunk)
            for msg in msgs:
                self.requests += 1
                resp = self._handle(msg)
                json_send(conn, resp)
        except json.JSONDecodeError:
            json_send(conn, {"type": "ERROR", "message": "Invalid JSON. Expect one JSON object per line."})
        except Exception as e:
            self.log.exception("Client error: %s", e)
            self._close_client(conn)

    def _handle(self, msg: dict) -> dict:
        mtype = msg.get("type")
        if mtype == "PING":
            return {"type": "PONG"}

        if mtype == "STATS":
            return {"type": "STATS-REPLY",
                    "uptime_s": round(time.time() - self.start_time, 3),
                    "keys": len(self.db),
                    "locks": len(self.locks),
                    "requests": self.requests}

        if mtype == "GET":
            key = msg.get("key")
            if not isinstance(key, str):
                return {"type": "GET-RESPONSE", "key": key, "value": None, "error": "key must be a string"}
            return {"type": "GET-RESPONSE", "key": key, "value": self.db.get(key)}

        if mtype == "QUERY":
            txid = msg.get("txid")
            key = msg.get("key")
            if not isinstance(txid, str) or not isinstance(key, str):
                return {"type": "QUERY-REPLY", "ok": False, "error": "txid and key must be strings"}
            current = self.locks.get(key)
            if current is None or current == txid:
                self.locks[key] = txid
                return {"type": "QUERY-REPLY", "txid": txid, "key": key, "ok": True}
            return {"type": "QUERY-REPLY", "txid": txid, "key": key, "ok": False, "error": "key locked"}

        if mtype == "ABORT":
            txid = msg.get("txid")
            key = msg.get("key")
            if isinstance(txid, str) and isinstance(key, str) and self.locks.get(key) == txid:
                del self.locks[key]
            return {"type": "ABORT-REPLY", "txid": txid, "key": key, "ok": True}

        if mtype == "COMMIT":
            txid = msg.get("txid")
            key = msg.get("key")
            value = msg.get("value")
            if not isinstance(txid, str) or not isinstance(key, str):
                return {"type": "COMMIT-REPLY", "ok": False, "error": "txid and key must be strings"}
            if self.locks.get(key) != txid:
                return {"type": "COMMIT-REPLY", "txid": txid, "key": key, "ok": False, "error": "not locked"}
            self.db[key] = value
            del self.locks[key]
            return {"type": "COMMIT-REPLY", "txid": txid, "key": key, "ok": True}

        return {"type": "ERROR", "message": f"Unknown type: {mtype}"}

    def _close_all(self) -> None:
        try:
            self.sel.close()
        except Exception:
            pass
        try:
            self.server.close()
        except Exception:
            pass
        for c in list(self.clients.keys()):
            self._close_client(c)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Worker node for a tiny distributed key-value store (2PC participant).")
    p.add_argument("--host", default="", help="Listen address (default: all interfaces)")
    p.add_argument("--port", type=int, required=True, help="Listen port")
    p.add_argument("--log-level", default="INFO", help="Logging level (DEBUG, INFO, WARNING)")
    return p.parse_args()

def main() -> None:
    args = parse_args()
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    Worker(args.host, args.port, args.log_level).serve_forever()

if __name__ == "__main__":
    main()
