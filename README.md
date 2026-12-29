# wqc-node (The Swarm Agent)

[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)
[![Status: Beta](https://img.shields.io/badge/Status-Beta-orange.svg)]()
[![CI](https://github.com/world-qc/wqc-node/actions/workflows/ci.yml/badge.svg)](https://github.com/world-qc/wqc-node/actions/workflows/ci.yml)

**Become the Computer.** `wqc-node` connects your local `wqc-core` engine to the World Quantum Computer (WQC) swarm over **libp2p**. It participates in the permissionless bid lottery, executes slice sub-tasks, and returns zk-STARK proofs via P2P streams.

Operational details (env vars, troubleshooting) live in [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

## Role in the WQC pipeline

```
client → wqc-orchestrator → wqc-node (this repo) → wqc-core
```

Task lifecycle (announce → bid → dispatch → compute → result) is normative in [wqc-docs `spec/architecture-current.md` §3](https://github.com/world-qc/wqc-docs/blob/main/spec/architecture-current.md#3-task-lifecycle).

This crate is not released on its own, and its crate version is not maintained.
It ships inside the [`wqc-miner`](https://github.com/world-qc/wqc-miner) release,
whose notes name the `wqc-node` commit each build used.

## Why Run a Node?

- **Democratize Quantum Access**: Contribute consumer hardware to a distributed simulation network.
- **Proof of Useful Work**: Compute real quantum circuits and STARK proofs—not meaningless hashes.
- **Fair Rewards**: Participation-based distribution (settlement is orchestrator-side today; on-chain claims are planned).

## Core Responsibilities

- **Swarm participation**: Subscribe to task announcements, submit signed bids, receive dispatches.
- **Slice execution**: Forward pruned circuits to `wqc-core`, collect `complex_result` or `sample_result` + STARK `proof`.
- **Result delivery**: Stream results back to the orchestrator on `/wqc/tensor-result/1.0.0`.
- **Leaf PCS**: When nominated via `/wqc/tensor-pcs-req/1.0.0`, call core `POST /leaf_pcs` and stream `/wqc/tensor-pcs/1.0.0`. Memory-gate **refuse** (422) is permanent; successful builds are cached in the PCS outbox for delivery retry.
- **PCS open call**: After majority nomination is exhausted, bid on `/wqc/tensor-pcs-bid/1.0.0` only if the connected core reports `pcs_memory_policy=spill` via `GET /sysinfo` (set `WQC_PCS_MEMORY_POLICY=spill` on **wqc-core**, not on the node). Nominated builders fetch the leaf proof from CAS, verify SHA-256, then prove and stream the bundle.
- **Crash recovery**: Persist pending tasks in SQLite and resume after restart.
- **Admin surface**: Expose `GET /status` and `GET /health` for local monitoring.

## Architecture

```
Orchestrator (libp2p :4001)
    │  Gossip: TaskAnnouncement
    │  Stream: /wqc/tensor-net/1.0.0      ← signed Bid
    │  Stream: /wqc/tensor-dispatch/1.0.0 → SubTask
    │  Stream: /wqc/tensor-result/1.0.0   ← Result + Proof
    │  Stream: /wqc/tensor-pcs-req/1.0.0  → LeafPcs request (majority or open-call builder)
    │  Stream: /wqc/tensor-pcs/1.0.0      ← LeafPcsBundle (nominated node only)
    │  Stream: /wqc/tensor-pcs-open/1.0.0 → CAS open-call announcement
    │  Stream: /wqc/tensor-pcs-bid/1.0.0  ← spill-policy open-call bid
    ▼
wqc-node (libp2p :4002, HTTP admin :8080)
    │  POST /compute
    ▼
wqc-core (HTTP or unix socket)
```

The node runs **one sub-task at a time** per process. The orchestrator tracks in-flight work per node and will not dispatch the next slice for the same parent task until the previous result is ingested.

## P2P (with orchestrator)

| Stage | Protocol |
| :--- | :--- |
| Announce | Gossip `wqc-global-announcements` or stream `/wqc/task-announce/1.0.0` |
| Bid | `/wqc/tensor-net/1.0.0` |
| Dispatch | `/wqc/tensor-dispatch/1.0.0` |
| Result | `/wqc/tensor-result/1.0.0` |

Leaf PCS streams (`/wqc/tensor-pcs-req/1.0.0`, `/wqc/tensor-pcs/1.0.0`, open-call announce/bid) are documented in the same spec. Framing, signature payloads, and message shapes are normative in [wqc-docs `spec/p2p-protocols.md`](https://github.com/world-qc/wqc-docs/blob/main/spec/p2p-protocols.md).

## Quick Start

### Prerequisites

- **Rust** 1.95+ (to build from source)
- **`wqc-core`** running and reachable (`WQC_CORE_URL`)
- **Orchestrator** libp2p bootstrap (discovered via HTTP at node startup)

### Generate a node key

The node identity is a 32-byte Ed25519 seed (Base64). The libp2p PeerID is derived from this key at startup.

```bash
# Example: generate a random 32-byte seed and encode
openssl rand -base64 32
```

Set `WQC_NODE_PRIVATE_KEY` to that value. On public testnet also set `WQC_TESTNET_NODE_KEY` from the dashboard.

### Minimal local run

```bash
export WQC_NODE_PRIVATE_KEY="<base64-32-byte-seed>"
export WQC_CORE_URL="http://localhost:3000"
export WQC_BOOTSTRAP_URLS="http://localhost:9000/api/v1/p2p/bootstrap"
export WQC_NODE_STAKE_WQC="0.05"
export WQC_MAX_MEMORY_GB="1"

cargo run --release
```

### Multi-node E2E (developers)

For a five-node reference stack (orchestrator, Redis, object store, cores, nodes), see [wqc-docs `examples/E2E.md`](https://github.com/world-qc/wqc-docs/blob/main/examples/E2E.md) and [`examples/compose.yml`](https://github.com/world-qc/wqc-docs/blob/main/examples/compose.yml). Requires separate checkouts of sibling repos (`wqc-core`, `wqc-orchestrator`, etc.) under one parent directory.

Typical node env in that layout:

```yaml
WQC_NODE_PRIVATE_KEY: <unique per node>
WQC_NODE_STAKE_WQC: "0.05"
WQC_CORE_URL: unix:/var/run/wqc-core-01.sock   # or http://wqc-core-02:3000
WQC_BOOTSTRAP_URLS: http://wqc-orchestrator-01:9000/api/v1/p2p/bootstrap
WQC_DATABASE_URL: sqlite:wqc-node-01.db
WQC_MAX_MEMORY_GB: "1"
WQC_P2P_LISTEN_PORT: "4002"
```

## Environment Variables

| Variable | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `WQC_NODE_PRIVATE_KEY` | yes | — | Base64 Ed25519 seed (32 bytes). Derives libp2p PeerID and bid signatures. |
| `WQC_BOOTSTRAP_URLS` | yes | — | Comma-separated full bootstrap HTTP(S) URLs (e.g. `http://host:9000/api/v1/p2p/bootstrap`). Failover left-to-right. |
| `WQC_CORE_URL` | no | `http://localhost:3000` | `wqc-core` base URL or `unix:/path/to.sock`. |
| `WQC_NODE_STAKE_WQC` | no | `0.05` | Human WQC amount sent as `stake_amount` (Planck integer on wire). |
| `WQC_TESTNET_NODE_KEY` | testnet | — | Node Key from [testnet.world-qc.io](https://testnet.world-qc.io). Derives `operator_id` and signs `operator_sig` on bids. Required on public testnet. |
| `WQC_MAX_MEMORY_GB` | no | unset = host−reserve | WQC RAM budget (GiB). Unset/empty → host total minus 1/2 GiB reserve, computed in bytes (a 3.8 GiB host gets 2.8 GiB; `memory_budget.rs`). Explicit value is capped the same way. When core reports WebGPU + `vram_budget_bytes`, bid envelope is `min(RAM, VRAM−1 GiB)`. Each bid further caps the RAM budget at the host's free memory plus core's resident memory (`process_memory_bytes`) less 512 MiB, read while the node is idle; while a sub-task runs, the last idle value stands. Startup figures are the ceiling. Derives `max_qubit_capability` as `floor(log2(budget / 16))` (dense `2^n × 16`) and `max_mps_qubits` as `0.8 × budget / (128² × 32)` for scalar slices (80% of the budget, like `sv_max_rows`). It also bounds `sv_max_rows`, the largest v2 (sv-stark) leaf the node advertises with bit 5: the gate rows whose estimated memory (from core `/sysinfo`) fits 80% of the RAM budget and whose measured time, ×1.5, fits both the orchestrator's v2 timeout (90 s + 50 µs per row) and `WQC_COMPUTE_TIMEOUT_SECS`; at most 2^22. |
| `WQC_COMPUTE_TIMEOUT_SECS` | no | `300` | Timeout for `POST /compute` to core. A task that announces a shorter deadline uses that instead. |
| `WQC_CPROOF_TIMEOUT_SECS` | no | `1800` | `WQC_COMPUTE_TIMEOUT_SECS` for a contraction proof job (bit 18), which may run up to its 30-minute deadline. Its bids (announcement `<task_id>:cproof`) are judged against it too. |
| `WQC_WORK_BUDGET_MARGIN` | no | `0.5` | Share of `min(deadline, WQC_COMPUTE_TIMEOUT_SECS)` (`WQC_CPROOF_TIMEOUT_SECS` for a proof job) the expected time of announced work, queue included, may use before the node skips the bid. |
| `WQC_WORK_OVERHEAD_SECS` | no | `5` | Proving and transfer time added to every work estimate. |
| `WQC_WORK_UNKNOWN_SECS` | no | `30` | What each held sub-task without announced work counts toward the queue when judging new work. |
| `WQC_CORE_HEALTH_FAIL_THRESHOLD` | no | `3` | Consecutive unreachable core errors before opening the health-gate. |
| `WQC_CORE_HEALTH_BACKOFF_SECS` | no | `30` | Seconds to skip core `/compute` and `/leaf_pcs` prove calls while the gate is open. |
| `WQC_P2P_LISTEN_PORT` | no | `4002` | TCP/QUIC listen port for libp2p. |
| `WQC_HTTP_HOST` | no | `0.0.0.0` | Admin API bind address (an IP address). wqc-miner passes `127.0.0.1`. |
| `WQC_HTTP_PORT` | no | `8080` | Admin API bind port. |
| `WQC_DATABASE_URL` | no | `sqlite:wqc-node.db` | SQLite path (`sqlite:` prefix optional). |
| `WQC_RESULT_RETRY_INTERVAL_SECS` | no | `5` | Background interval for retrying undelivered P2P results. |
| `WQC_PCS_RETRY_INTERVAL_SECS` | no | `30` | Background interval for retrying requested-but-undelivered leaf PCS bundles. |
| `WQC_PCS_UNREQUESTED_TTL_SECS` | no | `21600` | Drop a retained proof after this long with no PCS request (this node lost the proof-winner draw). |
| `WQC_PCS_REQUESTED_TTL_SECS` | no | `21600` | Drop a requested leaf PCS job after this long. The orchestrator stops waiting for it after its PCS timeout (2 h by default) and rejects later deliveries. For this and the two rows above, `0` or a negative value keeps the default. |
| `WQC_CHALLENGER_RPC_URL` | no | unset = off | L2 JSON-RPC of a SettlementV4 deployment. Turns on the challenger: after delivering a v2 leaf, the node checks its task's on-chain settlement during the challenge window against the evidence the orchestrator publishes (receipt with its payees and their signed payout bindings as fixed at finalize, root, wrap chain and leaves; wqc-docs `spec/zk-SNARK.md` §11.6). |
| `WQC_CHALLENGER_SETTLEMENT` | with the RPC URL | — | SettlementV4 address. |
| `WQC_CHALLENGER_CHAIN_ID` | with the RPC URL | — | L2 chain id (the payout bindings' chain). |
| `WQC_CHALLENGER_ORCH_URL` | no | bootstrap URL's origin | Orchestrator HTTP base the evidence is fetched from. |
| `WQC_CHALLENGER_PRIVATE_KEY` | no | unset = report only | L2 key that sends `challenge(taskId)` with the contract's bond. Without it a mismatch is only logged. |
| `WQC_CHALLENGER_POLL_SECS` | no | `5` | How often settled tasks are checked. A task without on-chain escrow is dropped at once; one with escrow but not yet settled is asked every 60 s, for at most a day. Evidence fetches time out after 120 s and stop at 256 MiB. |
| `WQC_CHALLENGER_MARGIN_SECS` | no | `120` | Evidence still unavailable when the window has less than this left is challenged. Leave room for recomputing the wrap digest (about a minute on a busy 4-vCPU host). |
| `WQC_CHALLENGER_CONCURRENCY` | no | `4` (1–64) | Settled tasks checked at once. Each holds its evidence (up to 256 MiB) and recomputes the wrap digest on a blocking thread: it verifies the root (about 300 MiB for a one-leaf root, more with more leaves) and rebuilds the seven wrap layers one at a time (about 180 MB each). Four at once may take 2–3 GiB or more (not measured); keep it low on a small host. On a busy 4-vCPU host each digest also takes several times as long as alone. Challenges are still sent one at a time. |
| `WQC_PCS_TIMEOUT_SECS` | no | `7200` | Wall-clock budget for core `POST /leaf_pcs` (open-call builds included). |
| `WQC_TASK_RETENTION_SECS` | no | `86400` | Delete `completed`/`failed` SQLite `tasks` older than this many seconds. `0` disables. |
| `WQC_TASK_PRUNE_INTERVAL_SECS` | no | `3600` | Background interval for terminal-task prune. |

## Admin HTTP API

| Endpoint | Description |
| :--- | :--- |
| `GET /health` | `{"status":"UP"}` |
| `GET /status` | Pending compute tasks, **outbox** pending results, `max_qubits`, `max_mps_qubits`, `max_memory_gib`, `memory_cap_source` (`ram`/`vram`), optional `vram_budget_gib`, core sysinfo, supported gates |
| `GET /metrics` | Prometheus exposition format |

`GET /status` reads `system_memory_used_kb`, `system_memory_total_kb`, and `cpu_usage_percent` from the connected `wqc-core` `GET /sysinfo`. **If core is unreachable the node still answers `200` with those three fields zeroed** instead of failing, so a monitor cannot tell a dead core from a genuine reading. The fetch failure is only written to the node log; no metric covers it (`wqc_node_core_requests_total` counts `POST /compute` outcomes, not this call). Poll core's own `/health` if you need to distinguish the two.

Task ingress and results use **P2P only**—there is no `/submit` or webhook endpoint on the node.

## Security Model

1. **Bootstrap trust**: At startup the node `GET`s `WQC_BOOTSTRAP_URLS`, then dials the returned multiaddrs and pins that orchestrator PeerID.
2. **Announcement authenticity**: Each `TaskAnnouncement` carries an orchestrator Ed25519 signature verified against the bootstrap `public_key_b64`.
3. **Dispatch authenticity**: Each `SubTask` carries an orchestrator Ed25519 `signature_v2` verified against the bootstrap `public_key_b64`. It covers every field the node acts on, the noise model among them; the node advertises capability bit 13 and refuses a dispatch without it, so it needs an orchestrator that sends it.
4. **Bid authenticity**: Each bid is signed with `WQC_NODE_PRIVATE_KEY` and includes a lottery proof for `bid_difficulty`.
5. **Capability gating**: Gates from `wqc-core` `GET /gates` map to `supported_features`; the node skips announcements it cannot execute.
6. **Trapdoor audits**: The orchestrator may inject golden sub-tasks; failures can lead to a ban on the orchestrator side.

## Upcoming

- libp2p DHT orchestrator discovery (replacing static bootstrap).
- On-chain economic layer (orchestrator / L2).

## Documentation

- [`docs/OPERATIONS.md`](docs/OPERATIONS.md) — operator runbook (env vars, lifecycle, troubleshooting)
- [wqc-docs `spec/p2p-protocols.md`](https://github.com/world-qc/wqc-docs/blob/main/spec/p2p-protocols.md) — wire formats and protocol IDs
- [wqc-docs `spec/architecture-current.md`](https://github.com/world-qc/wqc-docs/blob/main/spec/architecture-current.md) — swarm topology and off-chain economy
- [`wqc-core`](https://github.com/world-qc/wqc-core) — compute engine this process calls
- [`wqc-miner`](https://github.com/world-qc/wqc-miner) — operator launcher (bundles core + node)

## Requirements

- **Rust**: 1.95+ (see `AGENTS.md`)
- **`wqc-core`**: reachable at `WQC_CORE_URL`
- **RAM / VRAM**: `WQC_MAX_MEMORY_GB` sizes the RAM side of advertised qubit capability (unset = host−reserve). With WebGPU, bids also take `min` with core adapter VRAM (see env table). Advanced: `export WQC_MPS_MAX_BOND_DIM=…` before starting core lowers this node's χ limit (512 when unset); each bid advertises it as `max_bond_dim`, signed with `max_mps_qubits` and `sv_max_rows` in `signature_v2` (capability bit 10), so the orchestrator sends wider sweeps to other nodes. It does not change accuracy: core never truncates a result (see [`wqc-core` `doc/tn-engine.md`](https://github.com/world-qc/wqc-core/blob/main/doc/tn-engine.md))

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, coding guidelines, and the pull request process.

## License

Distributed under the GNU General Public License v3.0 (GPLv3). See `LICENSE` for more information.
