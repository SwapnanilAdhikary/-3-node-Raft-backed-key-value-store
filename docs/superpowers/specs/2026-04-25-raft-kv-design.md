## Raft consensus + key-value store (3 local nodes) — design

### Scope
- **What**: a minimal, correct Raft implementation that replicates a log across **3 local nodes** and applies committed entries to a deterministic **key-value state machine**.
- **Client semantics**: **linearizable** `GET/PUT/DELETE` by serving reads and writes from the **leader only**.
- **Non-goals (for now)**: dynamic membership, snapshots/compaction, TLS/auth, multi-key transactions.

### How the system fits together
Each node is one OS process with two HTTP servers:
- **Client HTTP API**: handles `GET/PUT/DELETE` on keys.
- **Raft RPC HTTP**: handles `RequestVote` and `AppendEntries` between peers.

Raft produces a committed, ordered stream of commands. The KV store is purely a state machine applied from that stream.

```mermaid
flowchart LR
  client[Client] --> api[HTTP_Client_API]
  api --> raft[Raft_Core]
  raft --> rpc[Raft_RPC_HTTP]
  rpc --> peers[Other_Nodes]
  raft --> wal[WAL_and_Metadata]
  raft --> apply[Apply_Loop]
  apply --> kv[KV_StateMachine]
```

### Node identity and configuration
Each node has:
- **nodeID**: stable string (e.g. `n1`, `n2`, `n3`)
- **apiAddr**: `host:port` for client API (e.g. `127.0.0.1:8081`)
- **raftAddr**: `host:port` for raft RPC (e.g. `127.0.0.1:9081`)
- **peers**: map `nodeID -> raftAddr`
- **dataDir**: per-node directory for persistence

Startup is via CLI flags, for example:
- `--id n1 --api :8081 --raft :9081 --peers n1=127.0.0.1:9081,n2=127.0.0.1:9082,n3=127.0.0.1:9083 --data data/n1`

### Client API (HTTP/JSON)
All endpoints are served by every node, but only the leader will execute them.

#### `PUT /kv/{key}`
Body:
```json
{"value":"..."}
```
Behavior:
- If leader: propose command, wait for commit+apply, return `200` with `{"ok":true}`.
- If not leader: `307` redirect to leader API address if known, else `503` with a leader hint.

#### `GET /kv/{key}`
Behavior:
- If leader: return `200` `{"found":true,"value":"..."}` or `404` `{"found":false}`.
- If not leader: redirect/503 as above.

#### `DELETE /kv/{key}`
Behavior matches PUT (propose + wait), returns `200`.

Leader discovery header/body:
- On non-leader responses, include best-effort leader hint fields, e.g. header `X-Raft-Leader-Id` and `X-Raft-Leader-Api`.

### Raft core

#### Persistent state (must survive restarts)
Stored in `dataDir/raft-meta.json`:
- `currentTerm` (uint64)
- `votedFor` (string or empty)
- `lastApplied` (uint64) (optional; derived from log is acceptable)

Stored in `dataDir/raft-wal.log`:
- append-only record of log entries (see WAL format below)

#### Volatile state
- `role`: follower | candidate | leader
- `leaderID`: best-effort, last known leader (from AppendEntries)
- `log[]`: in-memory slice of entries (rebuilt from WAL at startup)
- `commitIndex`: highest log index known committed
- `lastApplied`: highest log index applied to state machine

Leader-only volatile state:
- `nextIndex[peer]`: next log index to send each follower
- `matchIndex[peer]`: highest log index known replicated on each follower

#### Log entry format
Each entry has:
- `index` (uint64, starts at 1)
- `term` (uint64)
- `command` (bytes / JSON string)

Commands are logical operations on the KV store:
- `{"op":"put","key":"k","value":"v"}`
- `{"op":"del","key":"k"}`

#### Timers
- **Election timeout**: randomized per node, e.g. 300–600ms. Reset when:
  - valid `AppendEntries` received from current leader
  - vote granted to a candidate in current term
- **Heartbeat interval**: e.g. 100ms while leader.

#### RPC: RequestVote
Request:
- `term`, `candidateId`, `lastLogIndex`, `lastLogTerm`
Response:
- `term`, `voteGranted`

Rules:
- If request term < currentTerm → reject.
- If request term > currentTerm → update currentTerm, clear votedFor, become follower.
- Grant vote if:
  - (`votedFor` empty or equals candidateId) AND
  - candidate’s log is at least as up-to-date as receiver’s:
    - `lastLogTerm` > receiverLastLogTerm OR
    - (`lastLogTerm` == receiverLastLogTerm AND `lastLogIndex` >= receiverLastLogIndex)
- Persist `currentTerm` / `votedFor` **before** responding.

#### RPC: AppendEntries
Request:
- `term`, `leaderId`, `prevLogIndex`, `prevLogTerm`, `entries[]`, `leaderCommit`
Response:
- `term`, `success`, plus optional conflict hints (optimization; not required)

Rules:
- If request term < currentTerm → reject.
- If request term > currentTerm → update currentTerm, clear votedFor, become follower.
- Record `leaderId` as `leaderID` and reset election timer on valid term.
- Log consistency:
  - If `prevLogIndex` > lastLogIndex → reject.
  - If `prevLogIndex` > 0 and term at `prevLogIndex` != `prevLogTerm` → reject.
- If consistent, then:
  - delete any conflicting entries following `prevLogIndex`
  - append any new entries
  - persist appended entries to WAL
- Update `commitIndex = min(leaderCommit, lastLogIndex)` and apply entries in order.

#### Leader election
On election timeout:
- become candidate, increment term, vote for self (persist), reset election timer
- send RequestVote to all peers concurrently
- become leader on majority votes
- on leadership:
  - initialize `nextIndex` = lastLogIndex+1 for each peer
  - initialize `matchIndex` = 0
  - start heartbeat loop sending AppendEntries (empty entries) regularly

If any RPC response has a higher term:
- step down to follower, update term (persist), clear votedFor

#### Replication + commit
For each follower, leader sends AppendEntries with entries starting at `nextIndex[peer]`.
On success:
- set `matchIndex[peer]` to last entry sent
- set `nextIndex[peer] = matchIndex[peer] + 1`
On failure due to log inconsistency:
- decrement `nextIndex[peer]` (or use conflict hints if implemented) and retry.

Commit rule:
- leader advances `commitIndex` to the largest index \(N\) such that:
  - \(N > commitIndex\)
  - a majority have `matchIndex >= N` (including leader)
  - `log[N].term == currentTerm` (Raft’s restriction to avoid committing old-term entries via majority)

#### Apply loop and client acks
When `commitIndex` advances:
- apply entries \(`lastApplied+1 .. commitIndex`\) to KV in order
- for each applied entry, notify any waiter that proposed that entry (for client request completion)

### Persistence formats

#### `raft-meta.json`
Small JSON object written atomically (write temp + rename):
```json
{"currentTerm":3,"votedFor":"n2","leaderId":"n2"}
```
(`leaderId` is best-effort and can be omitted; correctness does not rely on it.)

#### `raft-wal.log`
Append-only JSON Lines (one log entry per line). Example:
```json
{"index":1,"term":1,"command":"{\"op\":\"put\",\"key\":\"a\",\"value\":\"1\"}"}
{"index":2,"term":1,"command":"{\"op\":\"del\",\"key\":\"a\"}"}
```
On startup:
- read `raft-meta.json`
- replay `raft-wal.log` to reconstruct in-memory log
- apply log entries up to `commitIndex` (for now, `commitIndex` can be derived conservatively as lastApplied; in this project we can set `commitIndex=lastLogIndex` only if single-node, otherwise start at 0 and let leader drive commits; simplest is to persist `commitIndex` too, but not strictly required for the first learning version)

### Correctness notes / invariants we rely on
- **Single leader per term**: ensured by majority voting with persistent `votedFor`.
- **Log matching**: enforced by `prevLogIndex/prevLogTerm` check and conflict deletion.
- **State machine safety**: apply only committed entries and in log order.
- **Linearizability**: leader-only reads + waiting for commit on writes.

### Observability (minimal)
Expose `GET /status` with:
- node id, role, term, commitIndex, lastApplied, leaderId, peers
This is primarily to make demos/debugging understandable.

### Implementation sequence (high-level)
1. Raft core in-memory log + term/vote persistence.
2. Raft RPC HTTP transport.
3. KV apply + propose/wait mechanism.
4. WAL for log entries + replay.
5. Integration tests + run scripts.

