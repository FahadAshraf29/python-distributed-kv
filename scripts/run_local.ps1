# Run a local demo on Windows PowerShell
# Usage: powershell -ExecutionPolicy Bypass -File scripts\run_local.ps1

$ErrorActionPreference = "Stop"

Start-Process -NoNewWindow python -ArgumentList "src\worker.py","--port","9101" | Out-Null
Start-Process -NoNewWindow python -ArgumentList "src\worker.py","--port","9102" | Out-Null
Start-Process -NoNewWindow python -ArgumentList "src\coordinator.py","--port","9000","--worker","127.0.0.1:9101","--worker","127.0.0.1:9102" | Out-Null

Start-Sleep -Seconds 1
python scripts\client_cli.py --host 127.0.0.1 --port 9000 get player1
python scripts\client_cli.py --host 127.0.0.1 --port 9000 set player9 "Kaka"
python scripts\client_cli.py --host 127.0.0.1 --port 9000 get player9

Write-Host "`nStop the background python processes manually if needed (Task Manager), or close the terminal sessions."
