# Protocol Reference (NDJSON)

All messages are JSON objects terminated by a newline (`\n`).
This is sometimes called NDJSON (newline-delimited JSON).

## Coordinator API (Client → Coordinator)

### GET
Request:
```json
{"type":"GET","key":"player1"}
```

Response:
```json
{"type":"GET-RESPONSE","key":"player1","value":"Ibrahimovich"}
```

### SET
Request:
```json
{"type":"SET","key":"player9","value":"Kaka"}
```

Response:
```json
{"type":"SET-RESPONSE","success":true,"txid":"<hex>"}
```

## Coordinator ↔ Worker messages

### PING / PONG
```json
{"type":"PING"}
{"type":"PONG"}
```

### QUERY / QUERY-REPLY (2PC Prepare)
Coordinator → Worker:
```json
{"type":"QUERY","txid":"<hex>","key":"k","value":"v"}
```

Worker → Coordinator:
```json
{"type":"QUERY-REPLY","txid":"<hex>","key":"k","ok":true}
```

### COMMIT / COMMIT-REPLY
Coordinator → Worker:
```json
{"type":"COMMIT","txid":"<hex>","key":"k","value":"v"}
```

Worker → Coordinator:
```json
{"type":"COMMIT-REPLY","txid":"<hex>","key":"k","ok":true}
```

### ABORT / ABORT-REPLY
Coordinator → Worker:
```json
{"type":"ABORT","txid":"<hex>","key":"k"}
```

Worker → Coordinator:
```json
{"type":"ABORT-REPLY","txid":"<hex>","key":"k","ok":true}
```

### STATS / STATS-REPLY
Coordinator → Worker:
```json
{"type":"STATS"}
```

Worker → Coordinator:
```json
{"type":"STATS-REPLY","uptime_s":12.34,"keys":5,"locks":0,"requests":42}
```
