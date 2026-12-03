use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::application::state::AppState;
use crate::domain::models::{ComputeTask, TaskResultPayload};
use crate::domain::result::{ResultMessage, MAX_LARGE_BODY};
use crate::infra::storage::{PendingResult, PendingResultKey, Storage};
use crate::transport::p2p::result_delivery::{build_result_wire_body, send_result_wire};

const DEFAULT_RETRY_INTERVAL_SECS: u64 = 5;

/// Results being sent, by (orchestrator, sub_task). A result is sent as soon
/// as it is queued, and a large one takes seconds; without this the retry
/// loop sent it a second time meanwhile.
static IN_FLIGHT: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();

/// Holds a result as in flight until dropped.
struct InFlight((String, String));

impl InFlight {
    /// `None` when a send of this result is already running.
    fn claim(orchestrator_pubkey: &str, sub_task_id: &str) -> Option<Self> {
        let key = (orchestrator_pubkey.to_string(), sub_task_id.to_string());
        let set = IN_FLIGHT.get_or_init(Default::default);
        let inserted = set
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.clone());
        // Build the guard only on success and after the lock is released:
        // a guard dropped here would take the lock again and clear the
        // other sender's claim.
        if inserted {
            Some(Self(key))
        } else {
            None
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(set) = IN_FLIGHT.get() {
            set.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.0);
        }
    }
}

/// Claims a queued result for the retry loop and reads its body. `None` when
/// it is being sent, or was delivered after it was listed. The first send
/// claims before queueing and deletes the row before letting go, so a row
/// read under the claim has not been delivered.
fn claim_queued(
    storage: &Storage,
    key: &PendingResultKey,
) -> anyhow::Result<Option<(InFlight, PendingResult)>> {
    let Some(claim) = InFlight::claim(&key.orchestrator_pubkey, &key.sub_task_id) else {
        return Ok(None);
    };
    Ok(storage
        .get_pending_result(key.id)?
        .map(|entry| (claim, entry)))
}

/// The failure to send instead of a body over [`MAX_LARGE_BODY`], which the
/// proxy would drop on every retry.
fn oversize_failure(
    body: &[u8],
    sub_task_id: &str,
    node_id: &str,
) -> anyhow::Result<Option<Vec<u8>>> {
    if body.len() <= MAX_LARGE_BODY {
        return Ok(None);
    }
    let error = format!("result of {} bytes is over the 32 MiB limit", body.len());
    tracing::error!("[Result Outbox] sub_task_id={sub_task_id}: {error}");
    crate::infra::metrics::record_result_oversize();
    ResultMessage::failure_json_bytes(sub_task_id, node_id, &error).map(Some)
}

/// A result queued for its first send, held in flight until dropped.
struct Queued {
    _claim: InFlight,
    id: i64,
    wire_body: Vec<u8>,
    succeeded: bool,
}

/// Claims the result, then queues it. `None` when an earlier result of the
/// same sub_task is still being sent: this one is queued and left to the
/// retry loop.
///
/// The claim comes first so that the retry loop never sees the row
/// unclaimed while the first send runs; claiming after queueing would let
/// it send the row again.
fn claim_and_queue(
    storage: &Storage,
    node_id: &str,
    task: &ComputeTask,
    payload: &TaskResultPayload,
) -> anyhow::Result<Option<Queued>> {
    let claim = InFlight::claim(&task.orchestrator_pubkey, &task.request.task_id);
    let (id, wire_body, succeeded) = queue_result(storage, node_id, task, payload)?;
    Ok(claim.map(|claim| Queued {
        _claim: claim,
        id,
        wire_body,
        succeeded,
    }))
}

/// Queues the wire body and records the task's status. Returns the row id,
/// the body, and whether it reports a success.
fn queue_result(
    storage: &Storage,
    node_id: &str,
    task: &ComputeTask,
    payload: &TaskResultPayload,
) -> anyhow::Result<(i64, Vec<u8>, bool)> {
    let sub_task_id = &task.request.task_id;
    let mut wire_body = build_result_wire_body(task, payload, node_id)?;
    let mut succeeded = payload.status == "success";
    if let Some(failure) = oversize_failure(&wire_body, sub_task_id, node_id)? {
        wire_body = failure;
        succeeded = false;
    }
    let id = storage.upsert_pending_result(&task.orchestrator_pubkey, sub_task_id, &wire_body)?;
    set_status(
        storage,
        &task.orchestrator_pubkey,
        sub_task_id,
        if succeeded { "completed" } else { "failed" },
    );
    Ok((id, wire_body, succeeded))
}

/// Turns an oversize body that a version without the check queued into a
/// failure, in the outbox and in the task's status.
fn replace_oversize(
    storage: &Storage,
    node_id: &str,
    entry: &mut PendingResult,
) -> anyhow::Result<()> {
    let Some(failure) = oversize_failure(&entry.wire_body, &entry.sub_task_id, node_id)? else {
        return Ok(());
    };
    entry.id =
        storage.upsert_pending_result(&entry.orchestrator_pubkey, &entry.sub_task_id, &failure)?;
    set_status(
        storage,
        &entry.orchestrator_pubkey,
        &entry.sub_task_id,
        "failed",
    );
    entry.wire_body = failure;
    Ok(())
}

fn set_status(storage: &Storage, orchestrator_pubkey: &str, sub_task_id: &str, status: &str) {
    if let Err(e) = storage.update_status(orchestrator_pubkey, sub_task_id, status) {
        tracing::error!(
            "Storage status update failed for sub_task_id={sub_task_id} owned by {orchestrator_pubkey}: {e}"
        );
    }
}

/// Persists the P2P wire payload, updates task status, and attempts delivery.
pub async fn deliver_result(
    state: Arc<AppState>,
    task: &ComputeTask,
    payload: &TaskResultPayload,
) -> anyhow::Result<()> {
    let sub_task_id = &task.request.task_id;
    let Some(queued) = claim_and_queue(&state.storage, &state.config.peer_id, task, payload)?
    else {
        tracing::info!(
            "[Result Outbox] sub_task_id={sub_task_id} is already being sent; queued for retry"
        );
        return Ok(());
    };
    let payload = queued.succeeded.then_some(payload);
    try_deliver_pending(state, &queued, payload, task).await
}

async fn try_deliver_pending(
    state: Arc<AppState>,
    queued: &Queued,
    payload: Option<&TaskResultPayload>,
    task: &ComputeTask,
) -> anyhow::Result<()> {
    let orchestrator_pubkey = &task.orchestrator_pubkey;
    let sub_task_id = &task.request.task_id;
    let wire_body = &queued.wire_body;
    match send_result_wire(state.clone(), wire_body).await {
        Ok(()) => {
            // By id: a body queued for this sub_task while this one was sent
            // stays for the retry loop.
            state.storage.delete_pending_result(queued.id)?;
            crate::application::challenger::watch_after_delivery(
                &state,
                orchestrator_pubkey,
                sub_task_id,
                wire_body,
            );
            crate::infra::metrics::record_result_delivery("initial", "ok");
            tracing::info!(
                "[Result Outbox] Delivered sub_task_id={} to orchestrator",
                sub_task_id
            );
            if let Some(payload) = payload {
                if let Some(proof) = payload.proof.as_ref() {
                    crate::application::pcs_outbox::retain_after_result(state.clone(), task, proof);
                }
            }
            Ok(())
        }
        Err(e) => {
            crate::infra::metrics::record_result_delivery("initial", "error");
            tracing::warn!(
                "[Result Outbox] Delivery failed for sub_task_id={} (queued for retry): {}",
                sub_task_id,
                e
            );
            Err(e)
        }
    }
}

pub fn spawn_retry_loop(state: Arc<AppState>) {
    let interval_secs = std::env::var("WQC_RESULT_RETRY_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_RETRY_INTERVAL_SECS);

    tokio::spawn(async move {
        let interval = Duration::from_secs(interval_secs);
        tracing::info!(
            "[Result Outbox] Retry loop started (interval={}s)",
            interval_secs
        );

        loop {
            tokio::time::sleep(interval).await;

            let pending = match state.storage.list_pending_result_keys() {
                Ok(keys) => keys,
                Err(e) => {
                    tracing::error!("[Result Outbox] Failed to list pending results: {}", e);
                    continue;
                }
            };

            if pending.is_empty() {
                continue;
            }

            tracing::debug!(
                "[Result Outbox] Retrying {} pending result(s)",
                pending.len()
            );

            for key in pending {
                // Read one body at a time: each can be tens of MB.
                let (_claim, mut entry) = match claim_queued(&state.storage, &key) {
                    Ok(Some(claimed)) => claimed,
                    Ok(None) => continue,
                    Err(e) => {
                        tracing::error!(
                            "[Result Outbox] Failed to load pending result {}: {e}",
                            key.id
                        );
                        continue;
                    }
                };
                if let Err(e) = replace_oversize(&state.storage, &state.config.peer_id, &mut entry)
                {
                    tracing::error!("[Result Outbox] {e}");
                }
                match send_result_wire(state.clone(), &entry.wire_body).await {
                    Ok(()) => {
                        crate::infra::metrics::record_result_delivery("retry", "ok");
                        crate::application::challenger::watch_after_delivery(
                            &state,
                            &entry.orchestrator_pubkey,
                            &entry.sub_task_id,
                            &entry.wire_body,
                        );
                        if let Err(e) = state.storage.delete_pending_result(entry.id) {
                            tracing::error!(
                                "[Result Outbox] Failed to delete delivered sub_task_id={}: {}",
                                entry.sub_task_id,
                                e
                            );
                        } else {
                            tracing::info!(
                                "[Result Outbox] Retry delivered sub_task_id={} after {} attempt(s)",
                                entry.sub_task_id,
                                entry.attempts
                            );
                        }
                        // Retain the proof on the retry path too: decoding it from the
                        // wire is cheap next to re-running compute if we are later
                        // named slice proof winner.
                        if let Ok(Some(task)) = state
                            .storage
                            .load_task(&entry.orchestrator_pubkey, &entry.sub_task_id)
                        {
                            if let Ok(Some(proof)) =
                                extract_proof_from_result_wire(&entry.wire_body)
                            {
                                crate::application::pcs_outbox::retain_after_result(
                                    state.clone(),
                                    &task,
                                    &proof,
                                );
                            }
                        }
                    }
                    Err(e) => {
                        crate::infra::metrics::record_result_delivery("retry", "error");
                        if let Err(inc_err) =
                            state.storage.increment_pending_result_attempts(entry.id)
                        {
                            tracing::error!(
                                "[Result Outbox] Failed to increment attempts for sub_task_id={}: {}",
                                entry.sub_task_id,
                                inc_err
                            );
                        }
                        tracing::debug!(
                            "[Result Outbox] Retry failed for sub_task_id={}: {}",
                            entry.sub_task_id,
                            e
                        );
                    }
                }
            }
        }
    });
}

fn extract_proof_from_result_wire(
    wire_body: &[u8],
) -> anyhow::Result<Option<crate::domain::models::Proof>> {
    let value: serde_json::Value = serde_json::from_slice(wire_body)?;
    if value.get("error").and_then(|e| e.as_str()).is_some() {
        return Ok(None);
    }
    let proof = value.get("proof").cloned();
    match proof {
        Some(p) if !p.is_null() => Ok(Some(serde_json::from_value(p)?)),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::models::{ComplexResult, Proof};

    fn task() -> ComputeTask {
        task_for("s")
    }

    fn task_for(sub_task_id: &str) -> ComputeTask {
        ComputeTask {
            request: serde_json::from_value(serde_json::json!({
                "task_id": sub_task_id, "circuit_id": "c", "qubit_count": 2, "original_qubit_count": 2,
                "slice_id": "0", "slice_assignments": [], "circuit": [],
            }))
            .expect("request"),
            orchestrator_pubkey: "orch".into(),
            budget: None,
            accepted_at_ms: 0,
            dispatch_deadline_secs: None,
        }
    }

    fn success(proof_bytes: usize) -> TaskResultPayload {
        TaskResultPayload {
            task_id: "s".into(),
            status: "success".into(),
            result_type: "statevector_scalar".into(),
            complex_result: Some(ComplexResult {
                real: 1.0,
                imag: 0.0,
            }),
            sample_result: None,
            expectation_result: None,
            proof: Some(
                serde_json::from_value::<Proof>(serde_json::json!({
                    "public_inputs": {
                        "circuit_id": "c", "sub_task_id": "s", "node_id": "n",
                        "slice_id": "0", "output_result_hash": "",
                    },
                    "stark_proof_b64": "A".repeat(proof_bytes),
                }))
                .expect("proof"),
            ),
            error: None,
            execution_time_ms: None,
            work_report: None,
        }
    }

    fn storage() -> Storage {
        crate::infra::metrics::init();
        let storage = Storage::new(":memory:").expect("storage");
        storage.save_task(&task()).expect("task");
        storage
    }

    /// (pending, completed, failed) tasks.
    fn counts(storage: &Storage) -> (u64, u64, u64) {
        storage.count_tasks_by_status().expect("counts")
    }

    #[test]
    fn a_body_at_the_limit_passes() {
        crate::infra::metrics::init();
        let body = |n| oversize_failure(&vec![b'x'; n], "s", "n").expect("failure");
        assert!(body(MAX_LARGE_BODY).is_none());
        assert!(body(MAX_LARGE_BODY + 1).is_some());
    }

    #[test]
    fn an_oversize_result_is_queued_as_a_failure() {
        let storage = storage();
        let (_, body, succeeded) = queue_result(&storage, "n", &task(), &success(16)).expect("ok");
        assert!(succeeded && extract_proof_from_result_wire(&body).unwrap().is_some());
        assert_eq!(counts(&storage), (0, 1, 0));

        let (_, body, succeeded) =
            queue_result(&storage, "n", &task(), &success(MAX_LARGE_BODY)).expect("ok");
        assert!(!succeeded);
        assert_eq!(counts(&storage), (0, 0, 1));
        let pending = storage.list_pending_results().expect("pending");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].wire_body, body);
        let v: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(
            (&v["sub_task_id"], &v["node_id"]),
            (&"s".into(), &"n".into())
        );
        assert!(v["error"]
            .as_str()
            .unwrap()
            .contains("over the 32 MiB limit"));
        assert!(extract_proof_from_result_wire(&body).unwrap().is_none());
    }

    fn key(storage: &Storage, sub_task_id: &str) -> PendingResultKey {
        storage
            .list_pending_result_keys()
            .unwrap()
            .into_iter()
            .find(|k| k.sub_task_id == sub_task_id)
            .expect("queued")
    }

    // The retry loop skips a result while its first send runs, and takes it
    // once that send gives up. Ids are unique per test: the set is global.
    #[test]
    fn the_retry_loop_skips_a_result_being_sent() {
        let storage = storage();
        let sending = InFlight::claim("orch", "in-flight-1").expect("first claim");
        storage
            .upsert_pending_result("orch", "in-flight-1", b"body")
            .unwrap();
        let key = key(&storage, "in-flight-1");
        assert!(InFlight::claim("orch", "in-flight-1").is_none());
        assert!(claim_queued(&storage, &key).unwrap().is_none());

        // The first send failed: the row stays and the retry loop takes it.
        drop(sending);
        let (claim, entry) = claim_queued(&storage, &key).unwrap().expect("queued");
        assert_eq!(entry.wire_body, b"body");
        assert!(InFlight::claim("orch", "in-flight-1").is_none());
        drop(claim);
        assert!(InFlight::claim("orch", "in-flight-1").is_some());
    }

    // A result listed before its first send delivered it is not sent again.
    #[test]
    fn the_retry_loop_skips_a_result_delivered_after_listing() {
        let storage = storage();
        let sending = InFlight::claim("orch", "in-flight-2").expect("first claim");
        storage
            .upsert_pending_result("orch", "in-flight-2", b"body")
            .unwrap();
        let key = key(&storage, "in-flight-2");
        storage.delete_pending_result(key.id).unwrap();
        drop(sending);
        assert!(claim_queued(&storage, &key).unwrap().is_none());
        assert!(InFlight::claim("orch", "in-flight-2").is_some());
    }

    // The first send holds the claim from before the row is queued until it
    // is done, so the retry loop cannot take the row meanwhile.
    #[test]
    fn the_first_send_holds_the_result_until_it_is_done() {
        let storage = storage();
        let task = task_for("in-flight-3");
        let queued = claim_and_queue(&storage, "n", &task, &success(16))
            .unwrap()
            .expect("claimed");
        let key = key(&storage, "in-flight-3");
        assert_eq!(key.id, queued.id);
        assert!(claim_queued(&storage, &key).unwrap().is_none());
        drop(queued);
        assert!(claim_queued(&storage, &key).unwrap().is_some());
    }

    // A result of a sub_task already being sent is queued and left to the
    // retry loop; the earlier send's delete does not remove it.
    #[test]
    fn a_result_queued_during_a_send_is_left_to_the_retry_loop() {
        let storage = storage();
        let task = task_for("in-flight-4");
        let first = claim_and_queue(&storage, "n", &task, &success(16))
            .unwrap()
            .expect("claimed");
        assert!(claim_and_queue(&storage, "n", &task, &success(32))
            .unwrap()
            .is_none());
        let key = key(&storage, "in-flight-4");
        assert_ne!(key.id, first.id);

        // The first send delivered its body and deletes it by id.
        storage.delete_pending_result(first.id).unwrap();
        drop(first);
        let (_claim, entry) = claim_queued(&storage, &key).unwrap().expect("left");
        assert_eq!(entry.id, key.id);
    }

    #[test]
    fn a_queued_oversize_body_is_replaced() {
        let storage = storage();
        storage.update_status("orch", "s", "completed").unwrap();
        storage
            .upsert_pending_result("orch", "s", &vec![b'x'; MAX_LARGE_BODY + 1])
            .unwrap();
        let mut entry = storage.list_pending_results().unwrap().remove(0);
        replace_oversize(&storage, "n", &mut entry).expect("replaced");
        assert!(entry.wire_body.len() < 1024);
        assert_eq!(
            storage.list_pending_results().unwrap()[0].wire_body,
            entry.wire_body
        );
        assert_eq!(counts(&storage), (0, 0, 1));
    }
}
