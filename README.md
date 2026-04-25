## Raft consensus + key-value store (3 local nodes)

Minimal Raft + KV store in Go:
- **3 nodes** on localhost
- **leader election** (RequestVote)
- **log replication** (AppendEntries)
- **linearizable** `GET/PUT/DELETE` by serving reads/writes from the **leader only**
- **persistence**: term/vote metadata + append-only WAL log

### API
- `GET /status`
- `PUT /kv/{key}` with JSON body `{"value":"..."}`
- `GET /kv/{key}`
- `DELETE /kv/{key}`

If you hit a follower, you’ll get `503 not leader` plus best-effort leader hints in headers.

### Run 3 nodes locally (PowerShell)

```powershell
Set-Location "c:\Users\adhik\Desktop\raft consencus+ Key value store"
.\scripts\run-3nodes.ps1
```

### Quick demo (PowerShell)

```powershell
# Assuming leader is on :8081 (check /status on each)
Invoke-RestMethod -Method Put -Uri http://127.0.0.1:8081/kv/a -ContentType application/json -Body '{"value":"1"}'
Invoke-RestMethod -Method Get -Uri http://127.0.0.1:8081/kv/a
Invoke-RestMethod -Method Delete -Uri http://127.0.0.1:8081/kv/a
```

### Notes
- Design spec: `docs/superpowers/specs/2026-04-25-raft-kv-design.md`
- This project intentionally defers snapshots/compaction and membership changes.

