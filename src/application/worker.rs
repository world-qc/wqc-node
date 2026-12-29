use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::mpsc;

use crate::application::accept_task::unix_now_ms;
use crate::application::ports::ResultSink;
use crate::application::state::AppState;
use crate::domain::models::{
    ComplexResult, ComputeRequest, ComputeTask, ExpectationResult, SampleResult, TaskResultPayload,
};
use crate::domain::work::compute_timeout;
use crate::infra::core_client::WqcCoreClient;

struct TaskResultData {
    result_type: String,
    complex_result: ComplexResult,
    sample_result: Option<SampleResult>,
    expectation_result: Option<ExpectationResult>,
    proof: crate::domain::models::Proof,
    execution_time_ms: u64,
    work_report: Option<crate::domain::models::WorkReport>,
}

pub async fn start_worker(
    state: Arc<AppState>,
    result_sink: Arc<dyn ResultSink>,
    mut rx: mpsc::Receiver<ComputeTask>,
) {
    tracing::info!("Worker: Started task processing loop");

    while let Some(task) = rx.recv().await {
        process_task(state.clone(), result_sink.clone(), task).await;
    }
}

async fn process_task(state: Arc<AppState>, result_sink: Arc<dyn ResultSink>, task: ComputeTask) {
    let task_id = task.request.task_id.clone();
    let pubkey = task.orchestrator_pubkey.clone();

    if !state
        .work
        .lock()
        .expect("work ledger")
        .start(&task_id, std::time::Instant::now())
    {
        tracing::info!(
            "Worker: Skipping task {} (reported as failed at its deadline)",
            task_id
        );
        return;
    }
    tracing::info!("Worker: Starting task {}", task_id);
    let waited = if task.accepted_at_ms == 0 {
        std::time::Duration::ZERO
    } else {
        std::time::Duration::from_millis(unix_now_ms().saturating_sub(task.accepted_at_ms))
    };
    let outcome = match compute_timeout(
        state.config.own_timeout_secs(task.request.cproof.is_some()),
        task.deadline_secs(),
        waited,
    ) {
        Some(timeout) => match crate::application::accept_task::check_free_memory(
            &task.request,
            &state.config,
            state.read_free_memory().await,
        ) {
            Ok(()) => execute_compute(&state.core_client, &task.request, timeout).await,
            // Memory taken since the bid: report it failed (no slash) rather than swap.
            Err(e) => Err(anyhow::anyhow!("{e}")),
        },
        // The orchestrator has given up on it; core would only delay the queue.
        None => Err(anyhow::anyhow!(
            "deadline passed after {}s in the node queue",
            waited.as_secs()
        )),
    };

    let payload = match outcome {
        Ok(data) => TaskResultPayload {
            task_id: task_id.clone(),
            status: "success".to_string(),
            result_type: data.result_type,
            complex_result: Some(data.complex_result),
            sample_result: data.sample_result,
            expectation_result: data.expectation_result,
            proof: Some(data.proof),
            error: None,
            execution_time_ms: Some(data.execution_time_ms),
            work_report: data.work_report,
        },
        Err(e) => {
            tracing::error!("Task {} failed: {}", task_id, e);
            failure_payload(&task_id, failure_reason(&e))
        }
    };

    let status = if payload.status == "error" {
        "failed"
    } else {
        "completed"
    };
    crate::infra::metrics::record_task_status(if payload.status == "error" {
        "error"
    } else {
        "success"
    });
    if let Err(e) = state.storage.update_status(&pubkey, &task_id, status) {
        tracing::error!(
            "Storage update failed for task {} owned by {}: {}",
            task_id,
            pubkey,
            e
        );
    }

    if let Err(e) = result_sink.send_result(&task, payload).await {
        tracing::error!("Result delivery failed for task {}: {}", task_id, e);
    }

    state.pending_tasks.fetch_sub(1, Ordering::SeqCst);
    state.work.lock().expect("work ledger").release(&task_id);
    tracing::info!("Worker: Finished task {}", task_id);
}

fn failure_payload(task_id: &str, reason: String) -> TaskResultPayload {
    TaskResultPayload {
        task_id: task_id.to_string(),
        status: "error".to_string(),
        result_type: String::new(),
        complex_result: None,
        sample_result: None,
        expectation_result: None,
        proof: None,
        error: Some(reason),
        execution_time_ms: None,
        work_report: None,
    }
}

/// Reports `task` as failed when its deadline passes while it waits in the
/// queue. The worker runs one sub-task at a time and checks the deadline only
/// when it takes one, which may be after the orchestrator has timed it out:
/// a sub-task queued behind a long one would then be penalized. Nothing to do
/// without a deadline.
pub fn watch_queue_deadline(state: Arc<AppState>, task: &ComputeTask) {
    let Some(deadline_secs) = task.deadline_secs() else {
        return;
    };
    let waited_ms = if task.accepted_at_ms == 0 {
        0
    } else {
        unix_now_ms().saturating_sub(task.accepted_at_ms)
    };
    let left = std::time::Duration::from_millis(
        (u64::from(deadline_secs) * 1000).saturating_sub(waited_ms),
    );
    let task = task.clone();
    tokio::spawn(async move {
        tokio::time::sleep(left).await;
        let task_id = task.request.task_id.clone();
        if !state
            .work
            .lock()
            .expect("work ledger")
            .expire_waiting(&task_id)
        {
            return;
        }
        let reason = format!("deadline passed after {deadline_secs}s in the node queue");
        tracing::warn!("Task {} failed: {}", task_id, reason);
        crate::infra::metrics::record_task_status("error");
        if let Err(e) = state
            .storage
            .update_status(&task.orchestrator_pubkey, &task_id, "failed")
        {
            tracing::error!("Storage update failed for task {}: {}", task_id, e);
        }
        state.pending_tasks.fetch_sub(1, Ordering::SeqCst);
        match state.result_sink.get() {
            Some(sink) => {
                if let Err(e) = sink
                    .send_result(&task, failure_payload(&task_id, reason))
                    .await
                {
                    tracing::error!("Result delivery failed for task {}: {}", task_id, e);
                }
            }
            None => tracing::error!("No result sink to report task {}", task_id),
        }
    });
}

/// Orchestrator-facing failure text. Includes the cause chain, not only the outer context.
fn failure_reason(err: &anyhow::Error) -> String {
    format!("{err:#}")
}

async fn execute_compute(
    core_client: &WqcCoreClient,
    request: &ComputeRequest,
    timeout: std::time::Duration,
) -> anyhow::Result<TaskResultData> {
    let start_time = std::time::Instant::now();
    let res = core_client.dispatch_task(request.clone(), timeout).await?;
    let execution_time_ms = start_time.elapsed().as_millis() as u64;

    Ok(TaskResultData {
        result_type: if res.result_type.is_empty() {
            "statevector_scalar".to_string()
        } else {
            res.result_type
        },
        complex_result: res.complex_result,
        sample_result: res.sample_result,
        expectation_result: res.expectation_result,
        proof: res.proof,
        execution_time_ms,
        work_report: res.work_report,
    })
}

#[cfg(test)]
mod tests {
    use super::failure_reason;

    #[test]
    fn failure_reason_includes_the_cause() {
        let err =
            anyhow::anyhow!("connection refused").context("Failed to send request to wqc-core");
        let msg = failure_reason(&err);
        assert!(msg.contains("Failed to send request to wqc-core"), "{msg}");
        assert!(msg.contains("connection refused"), "{msg}");
    }
}
