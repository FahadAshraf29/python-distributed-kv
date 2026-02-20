#!/usr/bin/env bash
set -euo pipefail

python3 src/worker.py --port 9101 --log-level INFO &
W1=$!
python3 src/worker.py --port 9102 --log-level INFO &
W2=$!
python3 src/coordinator.py --port 9000 --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 --log-level INFO &
C=$!

sleep 1
python3 scripts/client_cli.py --host 127.0.0.1 --port 9000 get player1
python3 scripts/client_cli.py --host 127.0.0.1 --port 9000 set player9 "Kaka"
python3 scripts/client_cli.py --host 127.0.0.1 --port 9000 get player9

kill $C $W1 $W2
