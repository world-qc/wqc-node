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
    /// The host's free memory and the core's own, read now; `None` when the core does not
    /// report its memory (an older core) or cannot be reached.
    pub async fn read_free_memory(&self) -> Option<crate::memory_budget::FreeMemory> {
        let info = self.core_client.get_system_info().await.ok()?;
        Some(crate::memory_budget::FreeMemory {
            available_bytes: crate::memory_budget::host_available_memory_bytes(),
            core_bytes: info.process_memory_bytes?,
        })
    }

    /// The RAM budget a bid advertises (docs `p2p-protocols.md` §5): the configured
    /// budget, capped by what is free ([`crate::memory_budget::live_ram_budget`]). Free
    /// memory is read only while the node holds no sub-task: while one runs, its own memory
    /// would count as taken, so the budget read when the node was last idle stands.
    pub async fn bid_ram_budget(&self) -> u64 {
        let free = if self.pending_tasks.load(Ordering::SeqCst) == 0 {
            self.read_free_memory().await
        } else {
            None
        };
        self.bid_ram_budget_from(free)
    }

    /// [`AppState::bid_ram_budget`] for a reading taken: ignored, and the last idle budget
    /// returned, while the node holds a sub-task.
    pub fn bid_ram_budget_from(&self, free: Option<crate::memory_budget::FreeMemory>) -> u64 {
        let configured = self.config.ram_budget_bytes();
        if self.pending_tasks.load(Ordering::SeqCst) > 0 {
            return self.idle_ram_budget.load(Ordering::SeqCst).min(configured);
        }
        let budget = crate::memory_budget::live_ram_budget(configured, free);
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
