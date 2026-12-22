use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use libp2p_stream::Control;
use tokio::sync::mpsc;

use crate::application::ports::{ResultSink, TaskIngress};
use crate::config::NodeConfig;
use crate::domain::models::ComputeTask;
use crate::domain::pcs::PcsOpenCall;
use crate::domain::work::WorkLedger;
use crate::infra::core_client::WqcCoreClient;
use crate::infra::storage::Storage;

pub struct AppState {
    pub task_sender: mpsc::Sender<ComputeTask>,
    pub pending_tasks: AtomicUsize,
    /// The RAM budget free memory left the last time the node held no sub-task
    /// ([`AppState::bid_ram_budget`]); the configured budget until then.
    pub idle_ram_budget: AtomicU64,
    pub core_client: Arc<WqcCoreClient>,
    pub http_client: reqwest::Client,
    pub config: NodeConfig,
    pub supported_gates: Vec<String>,
    pub storage: Storage,
    pub p2p_stream_control: tokio::sync::Mutex<Option<Arc<tokio::sync::Mutex<Control>>>>,
    /// Latest CAS open-call announcement per sub_task (presigned URL for builders).
    pub open_call_cache: tokio::sync::Mutex<HashMap<String, PcsOpenCall>>,
    /// Work budgets bid on and budgeted sub-tasks held.
    pub work: std::sync::Mutex<WorkLedger>,
    /// Where results go; set once at startup, before any task is accepted. A
    /// sub-task reported as failed at its deadline goes there too.
    pub result_sink: std::sync::OnceLock<Arc<dyn ResultSink>>,
}

impl AppState {
    /// The RAM budget a bid advertises (docs `p2p-protocols.md` §5): the configured
    /// budget, capped by the host's free memory less a margin
    /// ([`crate::memory_budget::live_ram_budget`]). The free memory is read only while the
    /// node holds no sub-task: while one runs, its own memory would count as taken, so the
    /// budget read when the node was last idle stands.
    pub fn bid_ram_budget(&self, available_bytes: impl FnOnce() -> u64) -> u64 {
        let configured = self.config.ram_budget_bytes();
        if self.pending_tasks.load(Ordering::SeqCst) > 0 {
            return self.idle_ram_budget.load(Ordering::SeqCst).min(configured);
        }
        let budget = crate::memory_budget::live_ram_budget(configured, available_bytes());
        self.idle_ram_budget.store(budget, Ordering::SeqCst);
        budget
    }
}

#[async_trait]
impl TaskIngress for AppState {
    async fn enqueue(&self, task: ComputeTask) -> Result<(), String> {
        self.task_sender
            .send(task)
            .await
            .map_err(|_| "Worker queue is full".to_string())
    }
}
