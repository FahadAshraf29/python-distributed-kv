#!/usr/bin/env python3
"""
Simple CLI client for the coordinator.
Sends one JSON request per line and prints the JSON response.

Examples:
  python scripts/client_cli.py --host 127.0.0.1 --port 9000 get player1
  python scripts/client_cli.py --host 127.0.0.1 --port 9000 set player9 "Kaka"
"""

import argparse
import json
import socket
import sys

def send(sock, obj):
    sock.sendall((json.dumps(obj) + "\n").encode("utf-8"))

def recv_line(sock):
    buf = b""
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            raise RuntimeError("connection closed")
        buf += chunk
        if b"\n" in buf:
            line, _rest = buf.split(b"\n", 1)
            return json.loads(line.decode("utf-8"))

def main():
    p = argparse.ArgumentParser(description="Client for the distributed KV coordinator")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("get")
    g.add_argument("key")

    s = sub.add_parser("set")
    s.add_argument("key")
    s.add_argument("value")

    args = p.parse_args()
    with socket.create_connection((args.host, args.port), timeout=3) as sock:
        if args.cmd == "get":
            send(sock, {"type": "GET", "key": args.key})
        else:
            send(sock, {"type": "SET", "key": args.key, "value": args.value})
        resp = recv_line(sock)
        print(json.dumps(resp, indent=2))

if __name__ == "__main__":
    main()
