use std::env;

use crate::domain::models::CoreSystemInfo;
use crate::domain::sv::{sv_max_rows, SvRates};
use crate::domain::work::TnRates;
use crate::memory_budget::{
    effective_memory_bytes, resolve_max_qubits_from_memory_gb,
    resolve_max_qubits_with_optional_vram, MemoryCapSource,
};
use anyhow::Context;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use ed25519_dalek::SigningKey;
use libp2p::identity::Keypair;
use libp2p::PeerId;
use num_bigint::BigInt;

use crate::infra::orchestrator::OrchestratorBootstrap;

#[derive(Clone)]
pub struct NodeConfig {
    /// libp2p PeerID string (used as node_id in P2P payloads).
    pub peer_id: String,
    pub core_url: String,
    /// Derived from memory budget (dense `2^n × 16` envelope); advertised in bids.
    pub max_qubits: usize,
    /// Compact width whose χ=128 MPS workspace fits the same budget. Scalar bids.
    pub max_mps_qubits: usize,
    /// Largest χ the core runs (`mps_max_bond_dim` in `/sysinfo`, the core's
    /// `WQC_MPS_MAX_BOND_DIM`); 0 until core answers. Advertised, signed, in bids.
    pub max_bond_dim: u32,
    /// Effective WQC memory budget (GiB) after host / optional VRAM caps.
    pub max_memory_gib: f64,
    /// Operator request from `WQC_MAX_MEMORY_GB` (`None` = unset → host−reserve).
    pub requested_memory_gib: Option<f64>,
    /// Host physical RAM at config load (bytes).
    pub host_total_memory_bytes: u64,
    /// Which envelope limited `max_memory_gib` (`ram` or `vram`).
    pub memory_cap_source: MemoryCapSource,
    /// Adapter VRAM budget from core `/sysinfo` when WebGPU (GiB), if known.
    pub vram_budget_gib: Option<f64>,
    /// The same, in bytes, as core reported it: [`NodeConfig::with_ram_budget`] intersects it
    /// again.
    pub vram_budget_bytes: Option<u64>,
    /// Core's v2 proving rates from `/sysinfo`; `None` when it proves no v2 leaves.
    /// [`NodeConfig::with_ram_budget`] derives `sv_max_rows` from them again.
    pub sv_rates: Option<SvRates>,
    pub compute_timeout_secs: u64,
    /// `WQC_CPROOF_TIMEOUT_SECS`: the compute timeout of a contraction proof job, which may
    /// run up to its 30-minute deadline (docs `zk-STARK.md` §6.8). 1800 s by default.
    pub cproof_timeout_secs: u64,
    /// Core's contraction rates from `/sysinfo`; `None` for an older core,
    /// and then the node does not bid on announced work.
    pub tn_rates: Option<TnRates>,
    /// Largest v2 leaf, in gate rows, this node proves (`domain::sv::sv_max_rows` from core's
    /// `/sysinfo`); 0 for none. Advertised in bids with capability bit 5.
    pub sv_max_rows: u64,
    /// Core proves mid-circuit circuits as v2 leaves too (`sv_dynamic` in `/sysinfo`), and
    /// this node proves v2 leaves at all: it advertises capability bit 6.
    pub sv_dynamic: bool,
    /// Core proves `statevector_scalar` and `expectation` as v2 leaves too and publishes their
    /// state (`sv_state_outputs` in `/sysinfo`): the node advertises capability bit 7.
    pub sv_state_outputs: bool,
    /// Core proves the tail of a circuit too deep for one v2 leaf (`sv_segments` in
    /// `/sysinfo`): the node advertises capability bit 8.
    pub sv_segments: bool,
    /// Core proves v2 leaves of up to 20 qubits (`sv_max_qubits` in `/sysinfo`): the node
    /// advertises capability bit 9 and budgets such a leaf's basis states.
    pub sv_wide: bool,
    /// Share of `min(deadline, compute timeout)` an estimate may use
    /// (`WQC_WORK_BUDGET_MARGIN`, default 0.5).
    pub work_budget_margin: f64,
    /// Proving and transfer added to every work estimate
    /// (`WQC_WORK_OVERHEAD_SECS`, default 5).
    pub work_overhead_secs: f64,
    /// What a held sub-task without work counts toward the queue
    /// (`WQC_WORK_UNKNOWN_SECS`, default 30).
    pub work_unknown_secs: f64,
    /// Wall-clock budget for deferred `POST /leaf_pcs` (default 7200s).
    pub pcs_timeout_secs: u64,
    pub signing_key: SigningKey,
    /// Comma-separated bootstrap endpoint URLs from env (full path, failover order).
    pub bootstrap_urls: Vec<String>,
    /// Bootstrap URL that successfully returned P2P discovery info.
    pub bootstrap_source_url: Option<String>,
    pub bootstrap_peers: Vec<String>,
    pub p2p_listen_port: u16,
    /// libp2p idle connection timeout in seconds (`WQC_P2P_IDLE_TIMEOUT_SECS`, default 60).
    pub p2p_idle_timeout_secs: u64,
    /// Address the admin HTTP API (`/status`, `/metrics`, `/health`) binds
    /// (`WQC_HTTP_HOST`, every interface by default, for probes and scrapes
    /// by host address; wqc-miner passes 127.0.0.1).
    pub http_host: std::net::IpAddr,
    pub http_port: u16,
    pub database_url: String,
    pub stake_amount: BigInt,
    pub orchestrator_peer_id: Option<PeerId>,
    /// Base64 Ed25519 public key of the trusted orchestrator (P2P dispatch + result trust).
    pub orchestrator_public_key: Option<String>,
    /// Economic operator identity (sha256 hex of derived operator pubkey).
    pub operator_id: Option<String>,
    /// Ed25519 key derived from `WQC_TESTNET_NODE_KEY` for operator bid signatures.
    pub operator_signing_key: Option<SigningKey>,
    /// SettlementV4 challenger (`WQC_CHALLENGER_*`); off unless an RPC URL is set.
    pub challenger: Option<ChallengerConfig>,
}

/// Checks this node's tasks settled on SettlementV4 (wqc-docs `spec/zk-SNARK.md` §11.6).
#[derive(Debug, Clone)]
pub struct ChallengerConfig {
    /// L2 JSON-RPC (`WQC_CHALLENGER_RPC_URL`).
    pub rpc_url: String,
    /// SettlementV4 address (`WQC_CHALLENGER_SETTLEMENT`).
    pub settlement: alloy::primitives::Address,
    /// L2 chain id (`WQC_CHALLENGER_CHAIN_ID`), the payout bindings' chain.
    pub chain_id: u64,
    /// Orchestrator HTTP base (`WQC_CHALLENGER_ORCH_URL`; default: the bootstrap URL's origin).
    pub orch_url: String,
    /// L2 key that pays the bond (`WQC_CHALLENGER_PRIVATE_KEY`); without it the node only
    /// reports what it would challenge.
    pub private_key: Option<String>,
    /// Poll interval (`WQC_CHALLENGER_POLL_SECS`, default 5).
    pub poll_secs: u64,
    /// Unavailable evidence is challenged once the window has less than this left
    /// (`WQC_CHALLENGER_MARGIN_SECS`, default 120: recomputing the wrap digest alone took about
    /// a minute on a busy 4-vCPU devnet).
    pub margin_secs: u64,
    /// Settled tasks checked at once (`WQC_CHALLENGER_CONCURRENCY`, default 4, at most 64):
    /// each holds its evidence (up to 256 MiB) and recomputes the wrap digest, which verifies
    /// the root (about 300 MiB for one leaf) and rebuilds seven wrap layers of about 180 MB
    /// one at a time. Four at once may take 2–3 GiB or more (not measured), and on a busy
    /// 4-vCPU host each digest takes several times as long.
    pub concurrency: usize,
}

impl ChallengerConfig {
    fn from_env() -> anyhow::Result<Option<Self>> {
        let rpc_url = env::var("WQC_CHALLENGER_RPC_URL").unwrap_or_default();
        if rpc_url.trim().is_empty() {
            return Ok(None);
        }
        let required = |name: &str| -> anyhow::Result<String> {
            let v = env::var(name).unwrap_or_default();
            anyhow::ensure!(
                !v.trim().is_empty(),
                "{name} is required with WQC_CHALLENGER_RPC_URL"
            );
            Ok(v.trim().to_string())
        };
        let number = |name: &str, default: u64| -> anyhow::Result<u64> {
            match env::var(name) {
                Ok(v) if !v.trim().is_empty() => v
                    .trim()
                    .parse()
                    .with_context(|| format!("{name} must be an integer")),
                _ => Ok(default),
            }
        };
        let private_key = env::var("WQC_CHALLENGER_PRIVATE_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty());
        Ok(Some(Self {
            rpc_url: rpc_url.trim().to_string(),
            settlement: required("WQC_CHALLENGER_SETTLEMENT")?
                .parse()
                .context("WQC_CHALLENGER_SETTLEMENT must be an address")?,
            chain_id: required("WQC_CHALLENGER_CHAIN_ID")?
                .parse()
                .context("WQC_CHALLENGER_CHAIN_ID must be an integer")?,
            orch_url: env::var("WQC_CHALLENGER_ORCH_URL")
                .unwrap_or_default()
                .trim()
                .to_string(),
            private_key,
            poll_secs: number("WQC_CHALLENGER_POLL_SECS", 5)?.max(1),
            margin_secs: number("WQC_CHALLENGER_MARGIN_SECS", 120)?,
            concurrency: number("WQC_CHALLENGER_CONCURRENCY", 4)?.clamp(1, 64) as usize,
        }))
    }
}

/// `http://host:port` of a bootstrap URL such as `http://host:port/api/v1/p2p/bootstrap`.
fn url_origin(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let host = rest.split('/').next()?;
    (!host.is_empty()).then(|| format!("{scheme}://{host}"))
}

/// The default `WQC_CPROOF_TIMEOUT_SECS`: a proof job's longest deadline.
pub const DEFAULT_CPROOF_TIMEOUT_SECS: u64 = 1800;

impl NodeConfig {
    /// The compute timeout this node keeps for a sub-task: `cproof_timeout_secs` for a
    /// contraction proof job, `compute_timeout_secs` for any other.
    pub fn own_timeout_secs(&self, cproof: bool) -> u64 {
        if cproof {
            self.cproof_timeout_secs
        } else {
            self.compute_timeout_secs
        }
    }

    /// Where the admin HTTP API listens: `WQC_HTTP_HOST` and `WQC_HTTP_PORT`.
    pub fn http_bind_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(self.http_host, self.http_port)
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let core_url =
            env::var("WQC_CORE_URL").unwrap_or_else(|_| "http://localhost:3000".to_string());
        let requested_memory_gib = parse_requested_memory_gib()?;
        let mut sys = System::new_with_specifics(
            RefreshKind::new().with_memory(MemoryRefreshKind::everything()),
        );
        sys.refresh_memory();
        let host_total_memory_bytes = sys.total_memory();
        let (max_qubits, max_mps_qubits, max_memory_gib) =
            resolve_max_qubits_from_memory_gb(requested_memory_gib, host_total_memory_bytes);
        let compute_timeout_secs = env::var("WQC_COMPUTE_TIMEOUT_SECS")
            .unwrap_or_else(|_| "300".to_string())
            .parse()
            .context("WQC_COMPUTE_TIMEOUT_SECS must be a valid positive integer")?;
        let cproof_timeout_secs = env::var("WQC_CPROOF_TIMEOUT_SECS")
            .unwrap_or_else(|_| DEFAULT_CPROOF_TIMEOUT_SECS.to_string())
            .parse()
            .context("WQC_CPROOF_TIMEOUT_SECS must be a valid positive integer")?;
        let work_budget_margin: f64 = env::var("WQC_WORK_BUDGET_MARGIN")
            .unwrap_or_else(|_| "0.5".to_string())
            .parse()
            .context("WQC_WORK_BUDGET_MARGIN must be a number")?;
        if !(work_budget_margin > 0.0 && work_budget_margin <= 1.0) {
            anyhow::bail!("WQC_WORK_BUDGET_MARGIN must be in (0, 1], got {work_budget_margin}");
        }
        let work_overhead_secs: f64 = env::var("WQC_WORK_OVERHEAD_SECS")
            .unwrap_or_else(|_| "5".to_string())
            .parse()
            .context("WQC_WORK_OVERHEAD_SECS must be a number")?;
        if !(work_overhead_secs >= 0.0 && work_overhead_secs.is_finite()) {
            anyhow::bail!("WQC_WORK_OVERHEAD_SECS must be non-negative, got {work_overhead_secs}");
        }
        let work_unknown_secs: f64 = env::var("WQC_WORK_UNKNOWN_SECS")
            .unwrap_or_else(|_| "30".to_string())
            .parse()
            .context("WQC_WORK_UNKNOWN_SECS must be a number")?;
        if !(work_unknown_secs >= 0.0 && work_unknown_secs.is_finite()) {
            anyhow::bail!("WQC_WORK_UNKNOWN_SECS must be non-negative, got {work_unknown_secs}");
        }
        let pcs_timeout_secs = env::var("WQC_PCS_TIMEOUT_SECS")
            .unwrap_or_else(|_| "7200".to_string())
            .parse()
            .context("WQC_PCS_TIMEOUT_SECS must be a valid positive integer")?;
        let signing_key = load_signing_key_from_env()?;
        let peer_id = libp2p_keypair_from_signing_key(&signing_key)?
            .public()
            .to_peer_id()
            .to_string();

        let bootstrap_urls: Vec<_> = env::var("WQC_BOOTSTRAP_URLS")
            .context(
                "WQC_BOOTSTRAP_URLS is required (comma-separated full bootstrap HTTP(S) URLs)",
            )?
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        if bootstrap_urls.is_empty() {
            anyhow::bail!("WQC_BOOTSTRAP_URLS must include at least one URL");
        }

        let p2p_listen_port = env::var("WQC_P2P_LISTEN_PORT")
            .unwrap_or_else(|_| "4002".to_string())
            .parse()
            .context("WQC_P2P_LISTEN_PORT must be a valid u16")?;

        let p2p_idle_timeout_secs = env::var("WQC_P2P_IDLE_TIMEOUT_SECS")
            .unwrap_or_else(|_| "60".to_string())
            .parse()
            .context("WQC_P2P_IDLE_TIMEOUT_SECS must be a valid positive integer")?;

        let http_host = parse_http_host(env::var("WQC_HTTP_HOST").ok().as_deref())?;

        let http_port = env::var("WQC_HTTP_PORT")
            .unwrap_or_else(|_| "8080".to_string())
            .parse()
            .context("WQC_HTTP_PORT must be a valid u16")?;

        let database_url =
            env::var("WQC_DATABASE_URL").unwrap_or_else(|_| "sqlite:wqc-node.db".to_string());

        let stake_wqc = env::var("WQC_NODE_STAKE_WQC").unwrap_or_else(|_| "0.05".to_string());
        let stake_amount =
            crate::domain::token::parse_wqc_to_planck(&stake_wqc).with_context(|| {
                format!("WQC_NODE_STAKE_WQC must be a valid WQC amount, got {stake_wqc:?}")
            })?;

        let requested_log = requested_memory_gib
            .map(|g| format!("{g:.2} GiB"))
            .unwrap_or_else(|| "unset (host−reserve)".into());
        tracing::info!(
            "Node Config Loaded: WQC memory budget = {:.2} GiB (requested {}, host total {} KiB, cap={}) → max_qubits = {}, max_mps_qubits = {}, compute timeout = {}s",
            max_memory_gib,
            requested_log,
            host_total_memory_bytes / 1024,
            MemoryCapSource::Ram.as_str(),
            max_qubits,
            max_mps_qubits,
            compute_timeout_secs,
        );
        tracing::info!("Node libp2p PeerID: {}", peer_id);
        tracing::info!("Node bid stake: {} WQC ({} pWQC)", stake_wqc, stake_amount);

        let (operator_id, operator_signing_key) = match env::var("WQC_TESTNET_NODE_KEY") {
            Ok(node_key) if !node_key.trim().is_empty() => {
                let (operator_id, key) =
                    crate::domain::operator::derive_operator_keypair(node_key.trim())?;
                tracing::info!(
                    "Operator ID loaded from WQC_TESTNET_NODE_KEY: {}",
                    operator_id
                );
                (Some(operator_id), Some(key))
            }
            _ => {
                tracing::warn!(
                        "WQC_TESTNET_NODE_KEY is not set; bids will be rejected (operator signature required)"
                    );
                (None, None)
            }
        };

        Ok(Self {
            peer_id,
            core_url,
            max_qubits,
            max_mps_qubits,
            max_memory_gib,
            requested_memory_gib,
            host_total_memory_bytes,
            memory_cap_source: MemoryCapSource::Ram,
            vram_budget_gib: None,
            vram_budget_bytes: None,
            sv_rates: None,
            compute_timeout_secs,
            cproof_timeout_secs,
            tn_rates: None,
            sv_max_rows: 0,
            max_bond_dim: 0,
            sv_dynamic: false,
            sv_state_outputs: false,
            sv_segments: false,
            sv_wide: false,
            work_budget_margin,
            work_overhead_secs,
            work_unknown_secs,
            pcs_timeout_secs,
            signing_key,
            bootstrap_urls,
            bootstrap_source_url: None,
            bootstrap_peers: Vec::new(),
            p2p_listen_port,
            p2p_idle_timeout_secs,
            http_host,
            http_port,
            database_url,
            stake_amount,
            orchestrator_peer_id: None,
            orchestrator_public_key: None,
            operator_id,
            operator_signing_key,
            challenger: ChallengerConfig::from_env()?,
        })
    }

    /// The RAM budget the node is configured with: `WQC_MAX_MEMORY_GB`, at most the host
    /// total less its reserve.
    pub fn ram_budget_bytes(&self) -> u64 {
        effective_memory_bytes(self.requested_memory_gib, self.host_total_memory_bytes)
    }

    /// This config with the capacity a RAM budget of `ram_bytes` gives, when that is below
    /// the configured one (docs `p2p-protocols.md` §5): the dense and MPS widths and
    /// `sv_max_rows`, and the v2 capability bits with it when no leaf fits. It never raises
    /// a capacity, so what a bid of it advertises the node also accepts.
    pub fn with_ram_budget(&self, ram_bytes: u64) -> NodeConfig {
        let mut config = self.clone();
        if ram_bytes >= self.ram_budget_bytes() {
            return config;
        }
        let (max_qubits, max_mps_qubits, max_memory_gib, source) =
            resolve_max_qubits_with_optional_vram(ram_bytes, self.vram_budget_bytes);
        config.max_qubits = max_qubits.min(self.max_qubits);
        config.max_mps_qubits = max_mps_qubits.min(self.max_mps_qubits);
        config.max_memory_gib = max_memory_gib.min(self.max_memory_gib);
        config.memory_cap_source = source;
        config.sv_max_rows =
            sv_max_rows(self.sv_rates, ram_bytes, self.compute_timeout_secs).min(self.sv_max_rows);
        let proves = config.sv_max_rows > 0;
        config.sv_dynamic &= proves;
        config.sv_state_outputs &= proves;
        config.sv_segments &= proves;
        config.sv_wide &= proves;
        config
    }

    /// After core `/sysinfo`: if WebGPU is active, take `min(RAM, VRAM−reserve)` for bids.
    pub fn apply_core_sysinfo(&mut self, info: &CoreSystemInfo) {
        self.max_bond_dim = u32::try_from(info.mps_max_bond_dim).unwrap_or(u32::MAX);
        self.tn_rates = TnRates::from_sysinfo(info.tn_seconds_per_byte, info.tn_seconds_per_flop);
        match self.tn_rates {
            Some(r) => tracing::info!(
                "Core contraction rates: {:.2} GB/s traffic, {:.2} Gflop/s; bidding on announced work",
                1e-9 / r.seconds_per_byte,
                1e-9 / r.seconds_per_flop.max(f64::MIN_POSITIVE)
            ),
            None => tracing::warn!(
                "Core reports no contraction rates; not bidding on tasks that announce work"
            ),
        }
        let ram_bytes =
            effective_memory_bytes(self.requested_memory_gib, self.host_total_memory_bytes);
        // v2 leaves prove on the CPU, so the RAM budget, not the VRAM-capped one.
        let sv_rates = SvRates::from_sysinfo(
            info.sv_seconds_per_row,
            info.sv_bytes_per_row,
            info.sv_base_bytes,
        );
        self.sv_rates = sv_rates;
        self.sv_max_rows = sv_max_rows(sv_rates, ram_bytes, self.compute_timeout_secs);
        self.sv_dynamic = self.sv_max_rows > 0 && info.sv_dynamic == Some(true);
        if self.sv_dynamic {
            tracing::info!("Core proves mid-circuit v2 leaves; advertising them");
        }
        self.sv_state_outputs = self.sv_max_rows > 0 && info.sv_state_outputs == Some(true);
        if self.sv_state_outputs {
            tracing::info!("Core proves scalar and expectation v2 leaves; advertising them");
        }
        self.sv_segments = self.sv_max_rows > 0 && info.sv_segments == Some(true);
        if self.sv_segments {
            tracing::info!("Core proves v2 segments of deep circuits; advertising them");
        }
        self.sv_wide = self.sv_max_rows > 0 && info.sv_max_qubits.is_some_and(|q| q >= 20);
        if self.sv_wide {
            tracing::info!("Core proves v2 leaves of up to 20 qubits; advertising them");
        }
        match sv_rates {
            Some(r) if self.sv_max_rows > 0 => tracing::info!(
                "Core proves v2 leaves at {:.0} µs per gate row; advertising sv_max_rows = {}",
                r.seconds_per_row * 1e6,
                self.sv_max_rows
            ),
            Some(_) => tracing::warn!(
                "Core proves v2 leaves, but none fits this node's memory and timeout"
            ),
            None => tracing::info!("Core does not prove v2 leaves; not advertising them"),
        }

        let vram_raw = if info.tn_backend_active.eq_ignore_ascii_case("webgpu") {
            info.vram_budget_bytes.filter(|&b| b > 0)
        } else {
            None
        };

        self.vram_budget_bytes = vram_raw;
        self.vram_budget_gib = vram_raw.map(|b| b as f64 / (1024.0 * 1024.0 * 1024.0));

        let (max_qubits, max_mps_qubits, max_memory_gib, source) =
            resolve_max_qubits_with_optional_vram(ram_bytes, vram_raw);

        if source != self.memory_cap_source
            || (max_memory_gib - self.max_memory_gib).abs() > 0.01
            || max_qubits != self.max_qubits
            || max_mps_qubits != self.max_mps_qubits
        {
            tracing::info!(
                "Memory budget after core sysinfo: {:.2} GiB → max_qubits = {}, max_mps_qubits = {} (cap={}, tn_backend={}, vram_budget_gib={:?})",
                max_memory_gib,
                max_qubits,
                max_mps_qubits,
                source.as_str(),
                info.tn_backend_active,
                self.vram_budget_gib,
            );
        }

        self.max_qubits = max_qubits;
        self.max_mps_qubits = max_mps_qubits;
        self.max_memory_gib = max_memory_gib;
        self.memory_cap_source = source;
    }

    pub fn apply_orchestrator_bootstrap(
        &mut self,
        bootstrap: OrchestratorBootstrap,
    ) -> anyhow::Result<()> {
        if bootstrap.multiaddrs.is_empty() {
            anyhow::bail!("orchestrator bootstrap returned no multiaddrs");
        }
        if let Some(c) = self.challenger.as_mut().filter(|c| c.orch_url.is_empty()) {
            c.orch_url = url_origin(&bootstrap.source_url).unwrap_or_default();
        }
        self.bootstrap_source_url = Some(bootstrap.source_url);
        self.orchestrator_peer_id = Some(bootstrap.peer_id);
        self.orchestrator_public_key = Some(bootstrap.public_key_b64);
        self.bootstrap_peers = bootstrap.multiaddrs;
        tracing::info!("Orchestrator libp2p PeerID: {}", bootstrap.peer_id);
        Ok(())
    }
}

/// `None` = env unset/empty → host−reserve. `Some` = explicit GiB request.
/// `WQC_HTTP_HOST`: an IP address; unset or empty means every interface.
fn parse_http_host(raw: Option<&str>) -> anyhow::Result<std::net::IpAddr> {
    match raw.map(str::trim) {
        None | Some("") => Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)),
        Some(h) => h
            .parse()
            .with_context(|| format!("WQC_HTTP_HOST {h:?} must be an IP address")),
    }
}

fn parse_requested_memory_gib() -> anyhow::Result<Option<f64>> {
    match env::var("WQC_MAX_MEMORY_GB") {
        Err(_) => Ok(None),
        Ok(s) if s.trim().is_empty() => Ok(None),
        Ok(s) => s
            .trim()
            .parse::<f64>()
            .map(Some)
            .context("WQC_MAX_MEMORY_GB must be a valid number"),
    }
}

fn load_signing_key_from_env() -> anyhow::Result<SigningKey> {
    let key_b64 = env::var("WQC_NODE_PRIVATE_KEY")
        .map_err(|_| anyhow::anyhow!("WQC_NODE_PRIVATE_KEY is required (base64 32-byte seed)"))?;
    let key_bytes = STANDARD
        .decode(key_b64.trim())
        .context("WQC_NODE_PRIVATE_KEY base64 decode failed")?;
    let key_array: [u8; 32] = key_bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("WQC_NODE_PRIVATE_KEY must decode to exactly 32 bytes"))?;
    Ok(SigningKey::from_bytes(&key_array))
}

pub fn libp2p_keypair_from_signing_key(signing_key: &SigningKey) -> anyhow::Result<Keypair> {
    Keypair::ed25519_from_bytes(signing_key.to_bytes())
        .map_err(|e| anyhow::anyhow!("failed to derive libp2p keypair: {:?}", e))
}

#[cfg(test)]
mod challenger_tests {
    #[test]
    fn url_origin_keeps_scheme_and_host() {
        assert_eq!(
            super::url_origin("http://orch:9001/api/v1/p2p/bootstrap").as_deref(),
            Some("http://orch:9001")
        );
        assert_eq!(super::url_origin("orch:9001"), None);
    }
}

#[cfg(test)]
mod http_host_tests {
    use super::parse_http_host;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn the_admin_http_host_defaults_to_every_interface_and_takes_loopback() {
        assert_eq!(
            parse_http_host(None).unwrap(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
        assert_eq!(
            parse_http_host(Some("")).unwrap(),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
        assert_eq!(
            parse_http_host(Some("127.0.0.1")).unwrap(),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert!(parse_http_host(Some("localhost")).is_err());
    }
}
