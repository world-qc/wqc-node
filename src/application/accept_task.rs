use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::application::ports::TaskIngress;
use crate::application::state::AppState;
use crate::domain::models::{ComputeRequest, ComputeTask};
use crate::domain::validation::validate_circuit_logic;
use crate::domain::work::Budget;

fn dispatch_payload_matches(existing: &ComputeTask, incoming: &ComputeTask) -> bool {
    if existing.orchestrator_pubkey != incoming.orchestrator_pubkey {
        return false;
    }
    let mut existing_req = existing.request.clone();
    let mut incoming_req = incoming.request.clone();
    existing_req.node_id = None;
    incoming_req.node_id = None;
    match (
        serde_json::to_vec(&existing_req),
        serde_json::to_vec(&incoming_req),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

pub fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn is_unique_violation(err: &impl std::fmt::Display) -> bool {
    err.to_string().contains("UNIQUE constraint failed")
}

fn log_duplicate_dispatch(task_id: &str) {
    tracing::debug!(
        sub_task_id = %task_id,
        "Ignoring duplicate SubTask dispatch (already accepted)"
    );
}

#[derive(Debug)]
pub enum AcceptTaskError {
    Validation(String),
    Storage(String),
    QueueFull,
}

impl std::fmt::Display for AcceptTaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AcceptTaskError::Validation(msg) => write!(f, "{msg}"),
            AcceptTaskError::Storage(msg) => write!(f, "{msg}"),
            AcceptTaskError::QueueFull => write!(f, "worker queue is full"),
        }
    }
}

impl std::error::Error for AcceptTaskError {}

/// Scalar slices use the χ=128 MPS width. Other modes stay on the dense envelope.
/// A zero MPS width falls back to the dense cap so an old config still accepts work.
pub fn compact_qubit_limit(output_mode: &str, max_qubits: usize, max_mps_qubits: usize) -> usize {
    match output_mode {
        "" | "statevector_scalar" if max_mps_qubits > 0 => max_mps_qubits,
        _ => max_qubits,
    }
}

/// A v2 leaf larger than this node advertised would run out of memory or time, and the node
/// would be slashed for it; refuse it instead (docs `p2p-protocols.md` §5). The node budgets
/// the leaf's effective rows (`wqc_sv_stark::leaf::sampling_effective_rows`), which count its
/// basis states above 16 qubits and, for a sampling leaf (`shots` > 0), its Born tables; a
/// leaf over 16 qubits also needs bit 9 (`wide`).
fn check_sv_leaf_rows(
    rows: u64,
    leaf_qubits: usize,
    shots: u64,
    sv_max_rows: u64,
    wide: bool,
) -> Result<(), AcceptTaskError> {
    if leaf_qubits > 16 && !wide {
        return Err(AcceptTaskError::Validation(format!(
            "v2 leaf on {leaf_qubits} qubits, but this node proves at most 16"
        )));
    }
    let Ok(shots32) = u32::try_from(shots) else {
        return Err(AcceptTaskError::Validation(format!(
            "v2 leaf of {shots} shots exceeds the 2^32 - 1 shots a v2 leaf can sample"
        )));
    };
    let effective =
        wqc_sv_stark::leaf::sampling_effective_rows(leaf_qubits, rows as usize, shots32);
    if effective > sv_max_rows {
        return Err(AcceptTaskError::Validation(format!(
            "v2 leaf of {rows} gate rows on {leaf_qubits} qubits with {shots} shots ({effective} effective) exceeds this node's sv_max_rows {sv_max_rows}"
        )));
    }
    Ok(())
}

/// Whether `request` fits the capacity of `config`: its width, and a v2 leaf's effective rows.
/// Acceptance checks it against what the node advertises; the worker checks it again against
/// the free memory when it starts the sub-task.
pub(crate) fn check_capacity(
    request: &ComputeRequest,
    config: &crate::config::NodeConfig,
) -> Result<(), AcceptTaskError> {
    let limit = compact_qubit_limit(
        &request.output_mode,
        config.max_qubits,
        config.max_mps_qubits,
    );
    if request.qubit_count > limit {
        return Err(AcceptTaskError::Validation(
            "Requested qubit_count exceeds node limit".to_string(),
        ));
    }
    if let Some(rows) = request.sv_leaf_rows {
        let qubits = sv_leaf_qubits(&request.circuit, request.qubit_count);
        // Only a sample_counts leaf samples; other modes carry no shots to a v2 leaf.
        let shots = if request.output_mode == "sample_counts" {
            request.shots.unwrap_or(0)
        } else {
            0
        };
        check_sv_leaf_rows(rows, qubits, shots, config.sv_max_rows, config.sv_wide)?;
    }
    Ok(())
}

/// Whether `request` fits what the host's free memory and the core's own (`free`) leave when the
/// worker starts it (docs `p2p-protocols.md` §5). Memory taken since the bid would leave the
/// node swapping or killed and then slashed for the timeout; a sub-task reported failed is
/// dispatched again without a slash.
pub(crate) fn check_free_memory(
    request: &ComputeRequest,
    config: &crate::config::NodeConfig,
    free: Option<crate::memory_budget::FreeMemory>,
) -> Result<(), AcceptTaskError> {
    let budget = crate::memory_budget::live_ram_budget(config.ram_budget_bytes(), free);
    check_capacity(request, &config.with_ram_budget(budget)).map_err(|e| {
        let gib = |b: u64| b as f64 / (1u64 << 30) as f64;
        let (available, core) = free.map_or((0, 0), |f| (f.available_bytes, f.core_bytes));
        AcceptTaskError::Validation(format!(
            "not enough free memory to start ({:.2} GiB free, core {:.2} GiB, {:.2} GiB usable): {e}",
            gib(available),
            gib(core),
            gib(budget),
        ))
    })
}

/// The qubits of the leaf the circuit becomes (`wqc_sv_stark::wire::parse_leaf`): the
/// register plus one ancilla per RESET that needs one. A circuit the reader refuses counts as
/// its register; core refuses it anyway.
fn sv_leaf_qubits(circuit: &[crate::domain::models::Gate], qubit_count: usize) -> usize {
    serde_json::to_string(circuit)
        .ok()
        .and_then(|json| wqc_sv_stark::wire::parse_leaf(&json, qubit_count).ok())
        .map_or(qubit_count, |c| c.qubits)
}

/// A tail (`sv_segment`) is only ever a v2 leaf on a node that proves tails: without
/// `sv_leaf_rows` core would run it as v1 over the whole circuit, and a node without
/// `sv_segments` did not bid for it.
fn check_sv_segment(
    has_segment: bool,
    rows: Option<u64>,
    sv_segments: bool,
) -> Result<(), AcceptTaskError> {
    if !has_segment {
        return Ok(());
    }
    if rows.unwrap_or(0) == 0 {
        return Err(AcceptTaskError::Validation(
            "sv_segment without sv_leaf_rows".to_string(),
        ));
    }
    if !sv_segments {
        return Err(AcceptTaskError::Validation(
            "sv_segment, but this node does not prove tails".to_string(),
        ));
    }
    Ok(())
}

/// A contraction proof job runs only on a core that proves contractions: an older core ignores
/// `cproof` and returns the slice's contraction, which the orchestrator refuses as a proof and
/// slashes. Bids already skip such a node (bit 18); this guards a dispatch that reaches it anyway.
fn check_cproof(has_cproof: bool, supported_gates: &[String]) -> Result<(), AcceptTaskError> {
    if has_cproof && !supported_gates.iter().any(|g| g == "CONTRACTION_PROOF") {
        return Err(AcceptTaskError::Validation(
            "cproof, but this node's core does not prove contractions".to_string(),
        ));
    }
    Ok(())
}

pub async fn accept_compute_task(
    state: &Arc<AppState>,
    mut request: ComputeRequest,
    orchestrator_pubkey: &str,
    budget: Option<Budget>,
    dispatch_deadline_secs: Option<u32>,
) -> Result<(), AcceptTaskError> {
    check_capacity(&request, &state.config)?;
    check_sv_segment(
        request.sv_segment.is_some(),
        request.sv_leaf_rows,
        state.config.sv_segments,
    )?;
    check_cproof(request.cproof.is_some(), &state.supported_gates)?;

    validate_circuit_logic(
        &request.circuit,
        request.qubit_count,
        &state.supported_gates,
    )
    .map_err(AcceptTaskError::Validation)?;

    request.node_id = Some(state.config.peer_id.clone());

    let task = ComputeTask {
        request,
        orchestrator_pubkey: orchestrator_pubkey.to_string(),
        budget,
        accepted_at_ms: unix_now_ms(),
        dispatch_deadline_secs,
    };

    if let Some(existing) = state
        .storage
        .load_task(orchestrator_pubkey, &task.request.task_id)
        .map_err(|e| AcceptTaskError::Storage(format!("task lookup failed: {e}")))?
    {
        if dispatch_payload_matches(&existing, &task) {
            log_duplicate_dispatch(&task.request.task_id);
            return Ok(());
        }
        return Err(AcceptTaskError::Storage(format!(
            "task_id {} already exists with a different payload",
            task.request.task_id
        )));
    }

    if let Err(e) = state.storage.save_task(&task) {
        if is_unique_violation(&e) {
            if let Ok(Some(existing)) = state
                .storage
                .load_task(orchestrator_pubkey, &task.request.task_id)
            {
                if dispatch_payload_matches(&existing, &task) {
                    log_duplicate_dispatch(&task.request.task_id);
                    return Ok(());
                }
            }
        }
        return Err(AcceptTaskError::Storage(format!("storage error: {e}")));
    }

    state.pending_tasks.fetch_add(1, Ordering::SeqCst);
    let sub_task_id = task.request.task_id.clone();
    state.work.lock().expect("work ledger").hold(
        &sub_task_id,
        task.request.bid_task_id().as_deref(),
        task.budget.as_ref(),
    );
    let watched = task.clone();
    if state.enqueue(task).await.is_err() {
        state.pending_tasks.fetch_sub(1, Ordering::SeqCst);
        state
            .work
            .lock()
            .expect("work ledger")
            .release(&sub_task_id);
        return Err(AcceptTaskError::QueueFull);
    }
    crate::application::worker::watch_queue_deadline(state.clone(), &watched);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::models::Gate;

    fn sample_task(task_id: &str) -> ComputeTask {
        ComputeTask {
            request: ComputeRequest {
                task_id: task_id.to_string(),
                parent_task_id: Some("parent-1".to_string()),
                circuit_id: "circuit-1".to_string(),
                node_id: Some("node-a".to_string()),
                qubit_count: 2,
                original_qubit_count: 3,
                slice_id: "0".to_string(),
                slice_assignments: vec![],
                circuit: vec![Gate {
                    r#type: "H".to_string(),
                    params: serde_json::json!([0]),
                }],
                required_votes: Some(2),
                mps_max_bond_dim: None,
                mps_site_order: None,
                mps_time_split: None,
                contraction_tree: None,
                output_mode: String::new(),
                classical_bit_count: None,
                shots: None,
                sample_seed: None,
                observables: vec![],
                noise_model: None,
                security_level: String::new(),
                sv_leaf_rows: None,
                sv_segment: None,
                cproof: None,
            },
            orchestrator_pubkey: "orch-pubkey".to_string(),
            budget: None,
            accepted_at_ms: 0,
            dispatch_deadline_secs: None,
        }
    }

    #[test]
    fn the_dispatch_deadline_wins_over_the_announced_one() {
        let mut task = sample_task("s");
        assert_eq!(task.deadline_secs(), None);
        task.budget = Some(Budget {
            deadline_secs: 300,
            expected_secs: 1.0,
        });
        assert_eq!(task.deadline_secs(), Some(300));
        task.dispatch_deadline_secs = Some(60);
        assert_eq!(task.deadline_secs(), Some(60));
        task.budget = None;
        assert_eq!(task.deadline_secs(), Some(60));
        // A task stored before this field existed reads without it.
        let mut json = serde_json::to_value(&task).expect("ser");
        json.as_object_mut()
            .unwrap()
            .remove("dispatch_deadline_secs");
        let old: ComputeTask = serde_json::from_value(json).expect("de");
        assert_eq!(old.deadline_secs(), None);
    }

    #[test]
    fn scalar_limit_uses_mps_width_and_other_modes_stay_dense() {
        assert_eq!(compact_qubit_limit("statevector_scalar", 26, 2048), 2048);
        assert_eq!(compact_qubit_limit("", 26, 2048), 2048);
        assert_eq!(compact_qubit_limit("expectation", 26, 2048), 26);
        assert_eq!(compact_qubit_limit("sample_counts", 26, 2048), 26);
        assert_eq!(compact_qubit_limit("statevector_scalar", 26, 0), 26);
    }

    #[test]
    fn refuses_v2_leaves_over_sv_max_rows() {
        assert!(check_sv_leaf_rows(1 << 18, 8, 0, 1 << 18, false).is_ok());
        assert!(check_sv_leaf_rows((1 << 18) + 1, 8, 0, 1 << 18, false).is_err());
        // Above 16 qubits: bit 9, and the states count: 2^16 rows on 17 qubits are 2^18.
        assert!(check_sv_leaf_rows(1 << 16, 17, 0, 1 << 18, false).is_err());
        assert!(check_sv_leaf_rows(1 << 16, 17, 0, 1 << 18, true).is_ok());
        assert!(check_sv_leaf_rows(1 << 16, 17, 0, (1 << 18) - 1, true).is_err());
        assert!(
            check_sv_leaf_rows(1, 8, 0, 0, false).is_err(),
            "a node without v2 refuses every leaf"
        );
    }

    /// A sampling leaf's Born tables count too: 2^17 rows on 16 qubits with 2^16 shots took
    /// 2.64 GiB, past a testnet miner's 2.25 GiB core, whose sv_max_rows is 354,942.
    #[test]
    fn refuses_sampling_leaves_whose_shots_overflow_sv_max_rows() {
        const TESTNET: u64 = 354_942;
        assert!(check_sv_leaf_rows(1 << 17, 16, 0, TESTNET, false).is_ok());
        assert!(check_sv_leaf_rows(1 << 17, 16, 1024, TESTNET, false).is_ok());
        assert!(check_sv_leaf_rows(1 << 17, 16, 1 << 16, TESTNET, false).is_err());
        // 327,680 rows fit unitary, not with the states a sampling leaf adds.
        assert!(check_sv_leaf_rows(327_680, 16, 0, TESTNET, false).is_ok());
        assert!(check_sv_leaf_rows(327_680, 16, 64, TESTNET, false).is_err());
        assert!(check_sv_leaf_rows(1, 2, u64::from(u32::MAX) + 1, u64::MAX, false).is_err());
    }

    #[test]
    fn refuses_a_tail_without_rows_or_tail_support() {
        assert!(check_sv_segment(false, None, false).is_ok());
        assert!(check_sv_segment(true, Some(1 << 10), true).is_ok());
        assert!(check_sv_segment(true, None, true).is_err());
        assert!(check_sv_segment(true, Some(0), true).is_err());
        assert!(check_sv_segment(true, Some(1 << 10), false).is_err());
    }

    #[test]
    fn refuses_a_proof_job_without_contraction_proofs() {
        let older = vec!["H".to_string()];
        let newer = vec!["H".to_string(), "CONTRACTION_PROOF".to_string()];
        assert!(check_cproof(false, &older).is_ok());
        assert!(check_cproof(true, &newer).is_ok());
        assert!(check_cproof(true, &older).is_err());
    }

    #[test]
    fn dispatch_payload_matches_ignores_node_id() {
        let mut other = sample_task("sub-1");
        other.request.node_id = Some("node-b".to_string());
        assert!(dispatch_payload_matches(&sample_task("sub-1"), &other));
    }

    #[test]
    fn dispatch_payload_rejects_different_circuit() {
        let mut other = sample_task("sub-1");
        other.request.circuit_id = "other-circuit".to_string();
        assert!(!dispatch_payload_matches(&sample_task("sub-1"), &other));
    }

    struct RecordingSink(std::sync::Mutex<Vec<crate::domain::models::TaskResultPayload>>);

    #[async_trait::async_trait]
    impl crate::application::ports::ResultSink for RecordingSink {
        async fn send_result(
            &self,
            _task: &ComputeTask,
            payload: crate::domain::models::TaskResultPayload,
        ) -> anyhow::Result<()> {
            self.0.lock().unwrap().push(payload);
            Ok(())
        }
    }

    // Free memory is read only while the node holds no sub-task; while one runs, the
    // budget read when it was last idle stands.
    #[test]
    fn a_bid_reads_free_memory_only_when_idle() {
        const GIB: u64 = 1 << 30;
        let free = |available_bytes| {
            Some(crate::memory_budget::FreeMemory {
                available_bytes,
                core_bytes: GIB / 2,
            })
        };
        let (state, _sink, _rx) = idle_state();
        assert_eq!(state.config.ram_budget_bytes(), 16 * GIB);
        assert_eq!(state.bid_ram_budget_from(free(9 * GIB)), 9 * GIB);
        state
            .pending_tasks
            .store(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(state.bid_ram_budget_from(free(GIB)), 9 * GIB);
        state
            .pending_tasks
            .store(0, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(state.bid_ram_budget_from(free(100 * GIB)), 16 * GIB);
        // An older core reports no memory: the configured budget.
        assert_eq!(state.bid_ram_budget_from(None), 16 * GIB);
    }

    #[tokio::test]
    async fn a_core_that_cannot_be_read_leaves_the_configured_budget() {
        let (state, _sink, _rx) = idle_state();
        assert_eq!(state.read_free_memory().await, None);
        assert_eq!(state.bid_ram_budget().await, 16 << 30);
    }

    // The admin API binds the configured host, not every interface: the
    // miner passes the loopback.
    #[test]
    fn the_admin_api_binds_the_configured_host() {
        let mut config = test_config();
        config.http_host = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        config.http_port = 18080;
        assert_eq!(
            config.http_bind_addr(),
            "127.0.0.1:18080".parse::<std::net::SocketAddr>().unwrap()
        );
    }

    fn test_config() -> crate::config::NodeConfig {
        crate::config::NodeConfig {
            peer_id: "node-a".to_string(),
            core_url: String::new(),
            max_qubits: 28,
            max_mps_qubits: 2048,
            max_memory_gib: 16.0,
            requested_memory_gib: Some(16.0),
            host_total_memory_bytes: 32 * 1024 * 1024 * 1024,
            memory_cap_source: crate::memory_budget::MemoryCapSource::Ram,
            vram_budget_gib: None,
            vram_budget_bytes: None,
            sv_rates: None,
            compute_timeout_secs: 300,
            cproof_timeout_secs: 1800,
            tn_rates: None,
            sv_max_rows: 0,
            max_bond_dim: 0,
            sv_dynamic: false,
            sv_state_outputs: false,
            sv_segments: false,
            sv_wide: false,
            work_budget_margin: 0.5,
            work_overhead_secs: 5.0,
            work_unknown_secs: 30.0,
            pcs_timeout_secs: 7200,
            signing_key: ed25519_dalek::SigningKey::from_bytes(&[1u8; 32]),
            bootstrap_urls: vec![],
            bootstrap_source_url: None,
            bootstrap_peers: vec![],
            p2p_listen_port: 0,
            p2p_idle_timeout_secs: 60,
            http_host: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            http_port: 0,
            database_url: String::new(),
            stake_amount: num_bigint::BigInt::from(0),
            orchestrator_peer_id: None,
            orchestrator_public_key: None,
            operator_id: None,
            operator_signing_key: None,
            challenger: None,
        }
    }

    /// A node with no worker running: accepted sub-tasks stay queued.
    fn idle_state() -> (
        Arc<AppState>,
        Arc<RecordingSink>,
        tokio::sync::mpsc::Receiver<ComputeTask>,
    ) {
        crate::infra::metrics::init();
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let config = test_config();
        let state = Arc::new(AppState {
            task_sender: tx,
            pending_tasks: std::sync::atomic::AtomicUsize::new(0),
            idle_ram_budget: std::sync::atomic::AtomicU64::new(config.ram_budget_bytes()),
            core_client: Arc::new(crate::infra::core_client::WqcCoreClient::new(
                "http://127.0.0.1:1",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(1),
            )),
            http_client: reqwest::Client::new(),
            config,
            supported_gates: vec!["H".to_string()],
            storage: crate::infra::storage::Storage::new(":memory:").unwrap(),
            p2p_stream_control: tokio::sync::Mutex::new(None),
            open_call_cache: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            work: std::sync::Mutex::new(Default::default()),
            result_sink: std::sync::OnceLock::new(),
        });
        let sink = Arc::new(RecordingSink(std::sync::Mutex::new(vec![])));
        let as_sink: Arc<dyn crate::application::ports::ResultSink> = sink.clone();
        let _ = state.result_sink.set(as_sink);
        (state, sink, rx)
    }

    fn valid_request(task_id: &str) -> ComputeRequest {
        let mut request = sample_task(task_id).request;
        request.circuit[0].params = serde_json::json!(0);
        request
    }

    // The worker starts a sub-task only if it fits what free memory leaves now.
    /// A proof job keeps the node's proof timeout, any other sub-task its compute timeout.
    #[test]
    fn a_proof_job_keeps_the_proof_timeout() {
        let config = test_config();
        assert_eq!(config.own_timeout_secs(true), 1800);
        assert_eq!(config.own_timeout_secs(false), 300);
    }

    #[test]
    fn a_sub_task_over_the_free_memory_is_not_started() {
        const GIB: u64 = 1 << 30;
        let config = test_config();
        let mut request = valid_request("wide");
        request.output_mode = "sample_counts".to_string();
        request.qubit_count = 28;
        check_capacity(&request, &config).expect("fits the configured budget");
        let free = |available_bytes| {
            Some(crate::memory_budget::FreeMemory {
                available_bytes,
                core_bytes: GIB / 2,
            })
        };
        // Free memory unknown, or plenty: it starts.
        check_free_memory(&request, &config, None).expect("not read");
        check_free_memory(&request, &config, free(20 * GIB)).expect("plenty free");
        // 2 GiB free and the core's 0.5 GiB leave 2 GiB: 27 qubits dense, not 28.
        let err = check_free_memory(&request, &config, free(2 * GIB)).unwrap_err();
        assert!(
            err.to_string().contains(
                "not enough free memory to start (2.00 GiB free, core 0.50 GiB, 2.00 GiB usable)"
            ),
            "{err}"
        );
    }

    #[tokio::test]
    async fn an_accepted_sub_task_still_queued_is_reported_failed_at_the_dispatch_deadline() {
        let (state, sink, _rx) = idle_state();
        let request = valid_request("queued");
        accept_compute_task(&state, request, "orch-pubkey", None, Some(1))
            .await
            .expect("accept");
        assert_eq!(state.pending_tasks.load(Ordering::SeqCst), 1);

        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

        let sent = sink.0.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].task_id, "queued");
        assert_eq!(sent[0].status, "error");
        assert!(sent[0]
            .error
            .as_deref()
            .unwrap()
            .contains("deadline passed after 1s in the node queue"));
        assert_eq!(state.pending_tasks.load(Ordering::SeqCst), 0);
        assert!(state.storage.get_pending_tasks().unwrap().is_empty());
        // The worker skips it when it gets there.
        assert!(!state
            .work
            .lock()
            .unwrap()
            .start("queued", std::time::Instant::now()));
    }

    #[tokio::test]
    async fn a_sub_task_the_worker_started_is_not_reported_at_the_deadline() {
        let (state, sink, _rx) = idle_state();
        let request = valid_request("running");
        accept_compute_task(&state, request, "orch-pubkey", None, Some(1))
            .await
            .expect("accept");
        assert!(state
            .work
            .lock()
            .unwrap()
            .start("running", std::time::Instant::now()));

        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

        assert!(sink.0.lock().unwrap().is_empty());
        assert_eq!(state.pending_tasks.load(Ordering::SeqCst), 1);
    }
}
