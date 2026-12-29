# wqc-node Operations

Operational reference for running a WQC worker node on **public testnet** or in a local E2E stack. Reflects the **libp2p P2P** architecture; there is no HTTP task ingress on the node.

Use this guide after reading `wqc-node/README.md`. The README is the entry point; this file is the runbook.

## Quick operator checklist

Before starting a node, confirm all of the following:

- `wqc-core` is running and reachable from `WQC_CORE_URL`
- `WQC_NODE_PRIVATE_KEY` is set to a Base64-encoded 32-byte Ed25519 seed
- `WQC_BOOTSTRAP_URLS` points at at least one working orchestrator bootstrap endpoint
- `WQC_MAX_MEMORY_GB` is set to a value that makes sense for the host
- the host can accept inbound libp2p traffic on `WQC_P2P_LISTEN_PORT` if needed by your network topology
- `jq` is available locally if you plan to use the sample status commands below

## Runtime layout

| Process | Default port | Role |
| :--- | :--- | :--- |
| `wqc-node` libp2p | `4002` (`WQC_P2P_LISTEN_PORT`) | Swarm traffic (TCP + QUIC). At most 64 inbound connections established, 16 in their handshake and 4 per peer; the node dials the orchestrator itself, so that connection is not counted. Strangers who fill the 64 also keep honest gossip peers out, but not the orchestrator |
| `wqc-node` HTTP | `8080` (`WQC_HTTP_PORT`) | Admin: `/health`, `/status`, **`/metrics`** |
| `wqc-core` | `3000` or unix socket | Circuit simulation + STARK proving |
| `wqc-orchestrator` libp2p | `4001` | Bootstrap peer for nodes |

Each node process executes **one sub-task at a time**. Throughput scales by adding nodes, not by raising per-node concurrency.

## Public participation model

- The node is a **worker**, not a client entrypoint.
- Task traffic is **P2P only**.
- The HTTP server is **admin-only** and meant for local checks.
- Rewards, burns, and client balances are maintained by the orchestrator-side off-chain ledger in the current testnet model.

## Required configuration

### `WQC_NODE_PRIVATE_KEY`

- Format: standard Base64 encoding of exactly **32 bytes** (Ed25519 seed).
- Used for: libp2p PeerID, bid Ed25519 signatures.
- **One key per node** in multi-node deployments.

### `WQC_BOOTSTRAP_URLS`

- Comma-separated **full** bootstrap endpoint URLs (path included).
- At startup the node `GET`s each URL in order until one succeeds; response fields `peer_id`, `public_key_b64`, and `multiaddrs` are kept in memory.
- Use multiple URLs for **failover** (first success wins).
- Example: `http://wqc-orchestrator-01:9000/api/v1/p2p/bootstrap`
- Backup example: `http://primary:9000/api/v1/p2p/bootstrap,http://backup:9000/api/v1/p2p/bootstrap`
- On P2P disconnect, the node redials the resolved multiaddrs with exponential backoff (1s → 60s cap).

Orchestrator must expose dialable libp2p addresses. In Docker set `WQC_P2P_ADVERTISE_ADDRS` on the orchestrator (listen bind `0.0.0.0` is not dialable from other containers).

### `WQC_CORE_URL`

- HTTP: `http://wqc-core-02:3000` or `http://localhost:3000`
- Unix domain socket (Linux): `unix:/var/run/wqc-core-01.sock` (requires `reqwest` unix feature; used in compose sidecar layout)

Core must expose `GET /gates`, `GET /sysinfo`, and `POST /compute`.

## Recommended minimal configuration

For most participants, these are the only variables you need to touch first:

```bash
export WQC_NODE_PRIVATE_KEY="<base64-32-byte-seed>"
export WQC_BOOTSTRAP_URLS="http://localhost:9000/api/v1/p2p/bootstrap"
export WQC_CORE_URL="http://localhost:3000"
export WQC_MAX_MEMORY_GB="1"
export WQC_NODE_STAKE_WQC="0.05"
```

Then start the node:

```bash
cargo run --release
```

## Optional configuration

| Variable | Default | Notes |
| :--- | :--- | :--- |
| `WQC_NODE_STAKE_WQC` | `0.05` | Parsed to Planck (pWQC) for bid `stake_amount`. Up to 18 fractional digits. |
| `WQC_TESTNET_NODE_KEY` | — | **Public testnet:** Node Key from the dashboard (`nk_…`). Derives operator identity and `operator_sig` on bids. Without it, bids are rejected. |
| `WQC_MAX_MEMORY_GB` | unset = host−reserve | WQC RAM budget (GiB). Unset/empty → **host total − reserve** (1 GiB if host < 16 GiB, else 2 GiB; see `memory_budget.rs`). Explicit values are capped the same way. With WebGPU, effective bid budget = `min(RAM, VRAM−1 GiB)`. Derives dense max qubits (`2^n × 16` bytes) and scalar `max_mps_qubits` (`N · 128² · 32` bytes within 80% of the budget). Nodes with `< 10` dense max qubits never bid (`NETWORK_MIN_QUBITS`). |
| `WQC_COMPUTE_TIMEOUT_SECS` | `300` | Per-request timeout to core. A task that announces a shorter deadline uses that instead. |
| `WQC_CPROOF_TIMEOUT_SECS` | `1800` | The same for a contraction proof job (bit 18), and what its bids are judged against. |
| `WQC_WORK_BUDGET_MARGIN` | `0.5` | Share of `min(deadline, WQC_COMPUTE_TIMEOUT_SECS)` announced work may use, queue included. |
| `WQC_WORK_OVERHEAD_SECS` | `5` | Proving and transfer time added to every work estimate. |
| `WQC_WORK_UNKNOWN_SECS` | `30` | What each held sub-task without announced work counts toward the queue. |
| `WQC_DATABASE_URL` | `sqlite:wqc-node.db` | Relative path is under the process working directory. |
| `WQC_P2P_LISTEN_PORT` | `4002` | Bind `0.0.0.0` on TCP and QUIC. |
| `WQC_HTTP_HOST` | `0.0.0.0` | Admin API bind address. Set `127.0.0.1` unless something off the host reads it (GKE probes and scrapes do). |
| `WQC_HTTP_PORT` | `8080` | Admin API only. |
| `WQC_RESULT_RETRY_INTERVAL_SECS` | `5` | Interval for background P2P result outbox retries. |
| `WQC_TASK_RETENTION_SECS` | `86400` | Age after which `completed`/`failed` `tasks` rows are deleted. `0` disables prune. |
| `WQC_TASK_PRUNE_INTERVAL_SECS` | `3600` | Background interval for terminal-task prune. |
| `RUST_LOG` | — | e.g. `info` or `wqc_node=debug` |

### Memory budget notes

`WQC_MAX_MEMORY_GB` is the main participant-facing sizing knob for **system RAM**.

- Unset or empty → no operator request cap; effective RAM budget = **host physical RAM minus reserve** (1 GiB on hosts under 16 GiB total, otherwise 2 GiB)
- An explicit value is still capped at that host−reserve ceiling — not a flat 80% rule (the 80% below is the share of this budget one workload may take)
- After connecting to core: if `tn_backend_active=webgpu` and `/sysinfo` reports `vram_budget_bytes`, bid envelope becomes `min(RAM_budget, VRAM_budget − 1 GiB)`; PCS remains RAM-only on core
- Startup logs and `GET /status` expose `memory_cap_source` (`ram` or `vram`)
- It then derives `max_qubits` from the dense envelope `2^n × 16` bytes, and `max_mps_qubits` from the χ=128 MPS workspace: the largest `N` whose `N · χ² · 32` bytes fit 80% of the budget, like `sv_max_rows`. The 80% applies after the RAM/VRAM intersection, so a WebGPU node advertises 80% of `min(RAM, VRAM − 1 GiB)`; the dense width takes the whole budget
- Both values are advertised. Scalar slices use `max_mps_qubits`. `sample_counts` and `expectation` stay on `max_qubits`

Examples:

- `1 GiB` budget → about `26` dense qubits, and `1638` MPS qubits
- `16 GiB` budget → about `30` dense qubits, and `26214` MPS qubits

If your node never bids, an overly small effective memory budget is one of the first things to check.

Signoff drill (multi-node scrape): [`wqc-docs/examples/e2e/signoff/06_memory_budget.sh`](https://github.com/world-qc/wqc-docs/blob/main/examples/e2e/signoff/06_memory_budget.sh).

## Lifecycle

### Startup

1. Load env → derive libp2p PeerID from `WQC_NODE_PRIVATE_KEY`.
2. `GET` first reachable URL from `WQC_BOOTSTRAP_URLS` → cache peer id, pubkey, multiaddrs.
3. Open SQLite; re-queue any `pending` tasks.
4. Sync supported gates from `wqc-core` `GET /gates`.
5. Start libp2p host: dial bootstrap, subscribe to gossip, accept stream protocols.
6. Start result outbox retry loop (`WQC_RESULT_RETRY_INTERVAL_SECS`, default 5s).
7. Start terminal-task prune loop (`WQC_TASK_RETENTION_SECS` / `WQC_TASK_PRUNE_INTERVAL_SECS`).
8. Start single worker loop and admin HTTP server.

### Healthy startup signals

Look for:

- successful bootstrap resolution
- successful `GET /gates` against `wqc-core`
- `P2P host started`
- `Connected to peer`

If those appear, the node is usually ready to receive announcements and submit bids.

### Task flow

1. **Announce** — Gossip or `/wqc/task-announce/1.0.0` delivers a signed `TaskAnnouncement` envelope.
2. **Bid** — If `required_features` and qubit caps match, mine lottery proof and send signed `Bid` on `/wqc/tensor-net/1.0.0`.
3. **Dispatch** — Orchestrator pushes signed `SubTask` on `/wqc/tensor-dispatch/1.0.0` (pinned orchestrator PeerID + Ed25519 signature check).
4. **Execute** — Validate circuit → persist SQLite → `POST /compute` to core.
5. **Result** — Build P2P wire body → upsert `pending_results` → deliver on `/wqc/tensor-result/1.0.0` → delete row on ACK. A body over 32 MiB is queued as a failure instead (the orchestrator's proxy would drop it every time).
6. **Retry** — Background loop re-sends any remaining `pending_results` rows.

### Crash recovery

| State | On restart |
| :--- | :--- |
| `tasks.status = pending` | Re-enqueued for compute |
| `pending_results` row present | Retry loop delivers when P2P is ready (no re-compute) |

`completed` / `failed` `tasks` rows older than `WQC_TASK_RETENTION_SECS` (default 24h) are deleted by a background prune loop, unless a matching `pending_results` outbox row still exists. After prune, a re-dispatched `task_id` is treated as new (idempotency window = retention). Set `WQC_TASK_RETENTION_SECS=0` to disable.

E2E signoff drill: [`wqc-docs/examples/e2e/signoff/03_node_restart.sh`](https://github.com/world-qc/wqc-docs/blob/main/examples/e2e/signoff/03_node_restart.sh) (records `/status` `pending_tasks` / `outbox_pending` around container restart).

## First checks after startup

```bash
curl -s "http://localhost:8080/health"
curl -s "http://localhost:8080/status" | jq .
curl -s "http://localhost:8080/metrics" | head
```

Pay attention to:

- `max_qubits`
- `max_memory_gib`
- `memory_cap_source` (`ram` or `vram`)
- optional `vram_budget_gib`
- `pending_tasks`
- `outbox_pending`
- core sysinfo visibility

## Multi-node E2E (developers)

Reference five-node Docker layout: [wqc-docs `examples/E2E.md`](https://github.com/world-qc/wqc-docs/blob/main/examples/E2E.md) and [`examples/compose.yml`](https://github.com/world-qc/wqc-docs/blob/main/examples/compose.yml).

- Five nodes (`wqc-node-01` … `05`), each with a unique `WQC_NODE_PRIVATE_KEY` and SQLite file.
- Shared bootstrap URL `http://wqc-orchestrator-01:9000/api/v1/p2p/bootstrap`; orchestrator advertises dialable P2P multiaddrs.
- `WQC_NODE_STAKE_WQC=0.05` on all nodes.
- `WQC_MAX_MEMORY_GB=1` is a reasonable small-host dev/test setting.

Requires separate checkouts of sibling repos under one parent directory; see the compose file header comment. Rebuild after code changes:

```bash
docker compose -f examples/compose.yml build wqc-node-01
docker compose -f examples/compose.yml up -d wqc-node-01
```

(Run from the `wqc-docs` repo root with paths as documented in `E2E.md`.)

## Health checks

```bash
# Admin API
curl -s "http://localhost:8080/health"
curl -s "http://localhost:8080/status" | jq .
curl -s "http://localhost:8080/metrics" | grep '^wqc_node_'

# Logs: confirm P2P listen + orchestrator connect
#   P2P host started (peer_id=..., listen_port=4002)
#   [P2P] Connected to peer <orchestrator-peer-id>
```

Useful interpretations:

- `health=UP` but no bids: usually capability mismatch, bootstrap issues, or no incoming tasks
- rising `outbox_pending` / `wqc_node_outbox_pending`: compute succeeded but result delivery is retrying
- rising `pending_tasks` / `wqc_node_pending_tasks`: core is slow, stuck, or timing out
- `wqc_node_p2p_orchestrator_connected == 0`: bootstrap / dial failure
- rising `wqc_node_core_timeouts_total`: raise `WQC_COMPUTE_TIMEOUT_SECS` or check core load

## Prometheus metrics

### Public / testnet path (orchestrator aggregation)

Each bid may include an unsigned `metrics_summary`. After the orchestrator accepts the bid it updates gauges on **`wqc-orchestrator:/metrics`** (already scraped by testnet Prometheus):

| Metric | Meaning |
| :--- | :--- |
| `wqc_orchestrator_node_pending_tasks{node_id}` | In-flight / queued sub-tasks |
| `wqc_orchestrator_node_outbox_pending{node_id}` | Result outbox depth |
| `wqc_orchestrator_node_p2p_connected_peers{node_id}` | Live libp2p connections |
| `wqc_orchestrator_node_p2p_orchestrator_connected{node_id}` | `1` if node believed it was linked |
| `wqc_orchestrator_node_core_timeouts_total{node_id}` | Process-lifetime core timeout count (snapshot) |
| `wqc_orchestrator_node_uptime_seconds{node_id}` | Node process uptime |
| `wqc_orchestrator_node_metrics_age_seconds{node_id}` | Seconds since last accepted summary |

Values only refresh when the node wins/submits another bid, so watch `metrics_age_seconds` for staleness.

### Local node exporter (optional)

`GET /metrics` on the admin HTTP port (default `8080`) exposes the full `wqc_node_*` catalog for local debugging. Do not expose this port on public hosts.

The node only declares stake in bids. Balance, rewards, and burns are handled by the orchestrator Redis ledger. See [architecture-current §4](https://github.com/world-qc/wqc-docs/blob/main/spec/architecture-current.md#4-off-chain-economy-live).

For public participants, this means:

- you do **not** need an on-chain wallet flow to run a node today
- the bid advertises `stake_amount`; the orchestrator reserves that amount from the operator stake account at dispatch. Public testnet stake is an off-chain Redis balance, not an on-chain lock
- settlement and faucet behavior are currently testnet services operated on the orchestrator side

| Concern | Where |
| :--- | :--- |
| Bid `stake_amount` | `WQC_NODE_STAKE_WQC` on node |
| Dev faucet / auto stake cap | `WQC_MAX_DEV_STAKE_WQC` on orchestrator |
| Dev auto-stake | `WQC_DEV_STAKE_AUTO` (default `0`; devnet compose `1`). Writes `staked` once. Does not fund the wallet |
| Gas from execution | `work_report` in P2P result → orchestrator `Gas_quantum` |

## Troubleshooting

| Symptom | Likely cause |
| :--- | :--- |
| `WQC_BOOTSTRAP_URLS is required` | Env not set in container/shell |
| `failed to resolve orchestrator P2P bootstrap` | Orchestrator HTTP down, or missing `WQC_P2P_ADVERTISE_ADDRS` |
| Node never bids | `supported_features` mismatch, derived `max_qubits` &lt; 10, or announcement qubits above capability |
| `[P2P Dispatch] Rejected subtask from unauthorized peer` | Dispatch from non-bootstrap PeerID |
| `failed to mine lottery proof within time window` | `bid_difficulty` too high for 10s window |
| `wqc-core returned error status` | Core down, timeout (`WQC_COMPUTE_TIMEOUT_SECS`), or OOM on large circuits |
| Pending tasks stuck after restart | Expected until core completes; check core logs |
| Task `failed` with `over the 32 MiB limit` | The result was too large to deliver (`wqc_node_results_oversize_total`); the orchestrator re-dispatches without slashing |
| Result delivery failed | P2P disconnect; row kept in `pending_results` and **retried automatically** (check `GET /status` → `outbox_pending`) |

### Recommended triage order

1. Check `GET /health`
2. Check `GET /status`
3. Check `wqc-node` logs for bootstrap / P2P errors
4. Check `wqc-core` logs for compute or memory failures
5. Verify the bootstrap endpoint by calling `WQC_BOOTSTRAP_URLS` directly

### Common public-testnet mistakes

- Using a bootstrap URL that is reachable over HTTP but returns undialable libp2p addresses
- Setting `WQC_MAX_MEMORY_GB` higher than the host can realistically sustain
- Pointing `WQC_CORE_URL` at a core instance that is up but missing expected endpoints
- Reusing the same node private key across multiple node processes

## Related docs

- [wqc-orchestrator README — P2P protocols](https://github.com/world-qc/wqc-orchestrator/blob/main/README.md#p2p-protocols-node-facing)
- [architecture-current — off-chain economy](https://github.com/world-qc/wqc-docs/blob/main/spec/architecture-current.md#4-off-chain-economy-live)
- [p2p-protocols.md](https://github.com/world-qc/wqc-docs/blob/main/spec/p2p-protocols.md) — wire formats
