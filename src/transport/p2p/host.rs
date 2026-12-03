use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use libp2p::gossipsub::{self, IdentTopic, IdentityTransform, MessageAuthenticity};
use libp2p::identify;
use libp2p::swarm::{NetworkBehaviour, Swarm, SwarmEvent};
use libp2p::{noise, tcp, yamux, Multiaddr, PeerId, SwarmBuilder};
use libp2p_stream as stream;
use tokio::sync::{mpsc, Mutex};
use tokio::time::Sleep;

use crate::application::state::AppState;
use crate::config::{libp2p_keypair_from_signing_key, NodeConfig};
use crate::domain::p2p::{
    parse_signed_announcement, ANNOUNCEMENT_TOPIC, PROTOCOL_ANNOUNCE, PROTOCOL_DISPATCH,
};
use crate::domain::pcs::{PROTOCOL_PCS_OPEN, PROTOCOL_PCS_REQUEST};
use crate::transport::p2p::accept::{self, Accepted};
use crate::transport::p2p::announce_handler::handle_announce_stream;
use crate::transport::p2p::bid_client::BidClient;
use crate::transport::p2p::dispatch_handler::handle_dispatch_stream;
use crate::transport::p2p::pcs_open_handler::handle_pcs_open_stream;
use crate::transport::p2p::pcs_request_handler::handle_pcs_request_stream;

/// What the orchestrator opens to a node.
const INBOUND_PROTOCOLS: [&str; 4] = [
    PROTOCOL_DISPATCH,
    PROTOCOL_ANNOUNCE,
    PROTOCOL_PCS_REQUEST,
    PROTOCOL_PCS_OPEN,
];

const BOOTSTRAP_REDIAL_INITIAL: Duration = Duration::from_secs(1);
const BOOTSTRAP_REDIAL_MAX: Duration = Duration::from_secs(60);

/// Exponential backoff for orchestrator bootstrap redial (1s, 2s, 4s, … capped at 60s).
fn bootstrap_redial_delay(attempt: u32) -> Duration {
    let shift = attempt.min(16);
    let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    BOOTSTRAP_REDIAL_INITIAL
        .saturating_mul(multiplier)
        .min(BOOTSTRAP_REDIAL_MAX)
}

/// The transport of a connection's address, without the address itself.
fn transport_of(addr: &Multiaddr) -> &'static str {
    use libp2p::multiaddr::Protocol;
    if addr.iter().any(|p| matches!(p, Protocol::QuicV1)) {
        "quic"
    } else if addr.iter().any(|p| matches!(p, Protocol::Tcp(_))) {
        "tcp"
    } else {
        "other"
    }
}

/// Why a connection closed. `None` is a clean close by either side.
fn close_cause(cause: Option<&libp2p::swarm::ConnectionError>) -> String {
    match cause {
        None => "closed".to_string(),
        Some(e) => e.to_string(),
    }
}

fn parse_bootstrap_addrs(peers: &[String]) -> Vec<Multiaddr> {
    peers
        .iter()
        .filter_map(|peer| match peer.parse::<Multiaddr>() {
            Ok(addr) => Some(addr),
            Err(e) => {
                tracing::warn!("Invalid bootstrap multiaddr '{}': {}", peer, e);
                None
            }
        })
        .collect()
}

fn dial_bootstrap_peers(swarm: &mut Swarm<NodeBehaviour>, addrs: &[Multiaddr], label: &str) {
    for addr in addrs {
        match swarm.dial(addr.clone()) {
            Ok(()) => tracing::info!("[P2P] {label} bootstrap peer {addr}"),
            Err(e) => tracing::warn!("[P2P] Failed to {label} bootstrap peer {addr}: {e}"),
        }
    }
}

/// (Re)subscribe to orchestrator announcements after a full reconnect.
///
/// rust-libp2p #1671: a local subscribe that predates the current connection often
/// never sends SUBSCRIBE to the new peer. Force unsubscribe→subscribe once per
/// reconnect cycle (tracked by `orch_gossip_live`), not once per transport —
/// dual TCP+QUIC must not unsubscribe on the second ConnectionEstablished or the
/// hub briefly loses the peer from `topic_peers`.
fn ensure_orchestrator_gossip_subscription(
    swarm: &mut Swarm<NodeBehaviour>,
    topic: &IdentTopic,
    orchestrator_peer_id: PeerId,
    orch_gossip_live: &mut bool,
) {
    swarm
        .behaviour_mut()
        .gossipsub
        .add_explicit_peer(&orchestrator_peer_id);

    if *orch_gossip_live {
        tracing::debug!(
            "[P2P Gossip] Additional orchestrator transport; keeping existing subscription"
        );
        return;
    }

    let _ = swarm.behaviour_mut().gossipsub.unsubscribe(topic);
    match swarm.behaviour_mut().gossipsub.subscribe(topic) {
        Ok(true) => {
            *orch_gossip_live = true;
            tracing::info!(
                "[P2P Gossip] Subscribed to {} after connecting to orchestrator",
                ANNOUNCEMENT_TOPIC
            );
        }
        Ok(false) => tracing::warn!(
            "[P2P Gossip] Forced subscribe to {} returned false",
            ANNOUNCEMENT_TOPIC
        ),
        Err(e) => tracing::warn!(
            "[P2P Gossip] Subscribe to {} failed: {:?}",
            ANNOUNCEMENT_TOPIC,
            e
        ),
    }
}

/// Drop local gossip interest when the orchestrator link is fully gone so the next
/// dial sends a fresh SUBSCRIBE control message (go-libp2p only tracks live subscriptions).
fn unsubscribe_orchestrator_announcements(swarm: &mut Swarm<NodeBehaviour>, topic: &IdentTopic) {
    if swarm.behaviour_mut().gossipsub.unsubscribe(topic) {
        tracing::info!(
            "[P2P Gossip] Unsubscribed from {} after orchestrator disconnect",
            ANNOUNCEMENT_TOPIC
        );
    } else {
        tracing::debug!(
            "[P2P Gossip] Already unsubscribed from {}",
            ANNOUNCEMENT_TOPIC
        );
    }
}

fn schedule_bootstrap_redial(attempt: u32, sleep: &mut Option<Pin<Box<Sleep>>>) {
    let delay = bootstrap_redial_delay(attempt);
    tracing::info!(
        "[P2P] Scheduling bootstrap redial in {:?} (attempt {})",
        delay,
        attempt
    );
    *sleep = Some(Box::pin(tokio::time::sleep(delay)));
}

#[derive(NetworkBehaviour)]
struct NodeBehaviour {
    identify: identify::Behaviour,
    gossipsub: gossipsub::Behaviour<IdentityTransform>,
    accept: accept::Behaviour,
    /// Outbound streams only.
    stream: stream::Behaviour,
}

pub fn spawn(config: NodeConfig, state: Arc<AppState>) {
    tokio::spawn(async move {
        if let Err(e) = run(config, state).await {
            tracing::error!("P2P host exited: {}", e);
        }
    });
}

async fn run(config: NodeConfig, state: Arc<AppState>) -> anyhow::Result<()> {
    let keypair = libp2p_keypair_from_signing_key(&config.signing_key)?;
    let local_peer_id = keypair.public().to_peer_id();
    let idle_timeout = Duration::from_secs(config.p2p_idle_timeout_secs);
    let orchestrator_peer_id = config
        .orchestrator_peer_id
        .ok_or_else(|| anyhow::anyhow!("orchestrator peer id not configured"))?;

    // Small star mesh: default D=6 never forms with a single bootstrap peer.
    let gossipsub_config = gossipsub::ConfigBuilder::default()
        .heartbeat_interval(Duration::from_secs(1))
        .mesh_n(1)
        .mesh_n_low(1)
        .mesh_n_high(3)
        .mesh_outbound_min(0)
        .flood_publish(true)
        .build()
        .map_err(|e| anyhow::anyhow!("gossipsub config: {}", e))?;

    let gossipsub_behaviour: gossipsub::Behaviour<IdentityTransform> = gossipsub::Behaviour::new(
        MessageAuthenticity::Signed(keypair.clone()),
        gossipsub_config,
    )
    .map_err(|e| anyhow::anyhow!("gossipsub behaviour: {}", e))?;

    let topic = IdentTopic::new(ANNOUNCEMENT_TOPIC);

    let (accept_behaviour, accepted) =
        accept::Behaviour::new(orchestrator_peer_id, &INBOUND_PROTOCOLS);
    let mut swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic()
        .with_behaviour(|key| {
            let identify =
                identify::Behaviour::new(identify::Config::new("/wqc/1.0.0".into(), key.public()));
            NodeBehaviour {
                identify,
                gossipsub: gossipsub_behaviour,
                accept: accept_behaviour,
                stream: stream::Behaviour::new(),
            }
        })?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(idle_timeout))
        .build();

    let bid_control = Arc::new(Mutex::new(swarm.behaviour().stream.new_control()));
    {
        let mut guard = state.p2p_stream_control.lock().await;
        *guard = Some(bid_control.clone());
    }

    spawn_stream_router(
        accepted,
        bid_control.clone(),
        config.clone(),
        state.clone(),
        orchestrator_peer_id,
    );

    let tcp_addr: Multiaddr = format!("/ip4/0.0.0.0/tcp/{}", config.p2p_listen_port).parse()?;
    let quic_addr: Multiaddr =
        format!("/ip4/0.0.0.0/udp/{}/quic-v1", config.p2p_listen_port).parse()?;
    swarm.listen_on(tcp_addr)?;
    swarm.listen_on(quic_addr)?;

    let bootstrap_addrs = parse_bootstrap_addrs(&config.bootstrap_peers);
    dial_bootstrap_peers(&mut swarm, &bootstrap_addrs, "Dialing");

    let mut redial_attempt: u32 = 0;
    let mut redial_sleep: Option<Pin<Box<Sleep>>> = None;
    // Cleared on full orchestrator disconnect; set after a successful force-subscribe.
    let mut orch_gossip_live = false;
    if !swarm
        .connected_peers()
        .any(|peer_id| *peer_id == orchestrator_peer_id)
    {
        // Orchestrator may still be starting (e.g. air rebuild). Retry until connected.
        schedule_bootstrap_redial(redial_attempt, &mut redial_sleep);
    }

    tracing::info!(
        "P2P host started (peer_id={}, listen_port={})",
        local_peer_id,
        config.p2p_listen_port
    );

    loop {
        tokio::select! {
            event = swarm.select_next_some() => {
                handle_swarm_event(
                    event,
                    &mut swarm,
                    &topic,
                    orchestrator_peer_id,
                    &bid_control,
                    &config,
                    &state,
                    &mut redial_attempt,
                    &mut redial_sleep,
                    &mut orch_gossip_live,
                );
            }
            _ = async {
                match &mut redial_sleep {
                    Some(sleep) => sleep.as_mut().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                redial_attempt = redial_attempt.saturating_add(1);
                dial_bootstrap_peers(&mut swarm, &bootstrap_addrs, "Redialing");
                redial_sleep = None;
                if !swarm
                    .connected_peers()
                    .any(|peer_id| *peer_id == orchestrator_peer_id)
                {
                    schedule_bootstrap_redial(redial_attempt, &mut redial_sleep);
                }
            }
        }
    }
}

/// Handles each accepted stream on its own task.
fn spawn_stream_router(
    mut accepted: mpsc::Receiver<Accepted>,
    control: Arc<Mutex<stream::Control>>,
    config: NodeConfig,
    state: Arc<AppState>,
    orchestrator_peer_id: PeerId,
) {
    tokio::spawn(async move {
        while let Some(Accepted { protocol, stream }) = accepted.recv().await {
            let (control, config, state) = (control.clone(), config.clone(), state.clone());
            tokio::spawn(async move {
                let result = match protocol {
                    PROTOCOL_DISPATCH => handle_dispatch_stream(state, config, stream).await,
                    PROTOCOL_ANNOUNCE => {
                        handle_announce_stream(stream, control, config, state, orchestrator_peer_id)
                            .await
                    }
                    PROTOCOL_PCS_REQUEST => handle_pcs_request_stream(state, config, stream).await,
                    PROTOCOL_PCS_OPEN => {
                        handle_pcs_open_stream(control, state, config, orchestrator_peer_id, stream)
                            .await
                    }
                    other => Err(anyhow::anyhow!("no handler for {other}")),
                };
                if let Err(e) = result {
                    tracing::warn!("[P2P] Failed to handle {protocol} stream: {e}");
                }
            });
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn handle_swarm_event(
    event: SwarmEvent<NodeBehaviourEvent>,
    swarm: &mut Swarm<NodeBehaviour>,
    topic: &IdentTopic,
    orchestrator_peer_id: PeerId,
    bid_control: &Arc<Mutex<stream::Control>>,
    config: &NodeConfig,
    state: &Arc<AppState>,
    redial_attempt: &mut u32,
    redial_sleep: &mut Option<Pin<Box<Sleep>>>,
    orch_gossip_live: &mut bool,
) {
    match event {
        SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(gossipsub::Event::Subscribed {
            peer_id,
            topic: subscribed_topic,
        })) => {
            tracing::info!(
                "[P2P Gossip] Peer {} subscribed to {}",
                peer_id,
                subscribed_topic
            );
        }
        SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(gossipsub::Event::Message {
            message,
            ..
        })) => {
            let Some(orchestrator_pubkey) = config.orchestrator_public_key.as_deref() else {
                tracing::warn!(
                    "[P2P Gossip] Ignoring announcement on {}: orchestrator public key not configured",
                    message.topic
                );
                return;
            };

            match parse_signed_announcement(&message.data, orchestrator_pubkey) {
                Ok(announcement) => {
                    tracing::info!(
                        "[P2P Gossip] TaskAnnouncement task_id={} qubits={} difficulty={}",
                        announcement.task_id,
                        announcement.global_qubit_count,
                        announcement.bid_difficulty
                    );

                    let control = bid_control.clone();
                    let node_config = config.clone();
                    let node_state = state.clone();
                    let announcement_clone = announcement.clone();
                    tokio::spawn(async move {
                        let client = BidClient::new(control, node_config, node_state);
                        if let Err(e) = client
                            .submit_bid(announcement_clone, orchestrator_peer_id)
                            .await
                        {
                            tracing::warn!("[P2P Bid] Failed to submit bid: {}", e);
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!(
                        "[P2P Gossip] Failed to decode announcement on topic {}: {}",
                        message.topic,
                        e
                    );
                }
            }
        }
        SwarmEvent::NewListenAddr { address, .. } => {
            tracing::info!(
                "[P2P] Listening on {}/p2p/{}",
                address,
                swarm.local_peer_id()
            );
        }
        SwarmEvent::ConnectionEstablished { peer_id, .. } => {
            tracing::info!("[P2P] Connected to peer {}", peer_id);
            crate::infra::metrics::set_connected_peers(swarm.connected_peers().count());
            if peer_id == orchestrator_peer_id {
                *redial_attempt = 0;
                *redial_sleep = None;
                crate::infra::metrics::set_orchestrator_connected(true);
                ensure_orchestrator_gossip_subscription(swarm, topic, peer_id, orch_gossip_live);
            }
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            endpoint,
            num_established,
            cause,
            ..
        } => {
            tracing::info!(
                "[P2P] Disconnected from peer {} ({}, {} left): {}",
                peer_id,
                transport_of(endpoint.get_remote_address()),
                num_established,
                close_cause(cause.as_ref())
            );
            crate::infra::metrics::set_connected_peers(swarm.connected_peers().count());
            if peer_id == orchestrator_peer_id {
                let still_connected = swarm.is_connected(&orchestrator_peer_id);
                crate::infra::metrics::set_orchestrator_connected(still_connected);
                if !still_connected {
                    unsubscribe_orchestrator_announcements(swarm, topic);
                    *orch_gossip_live = false;
                }
                schedule_bootstrap_redial(*redial_attempt, redial_sleep);
            }
        }
        SwarmEvent::OutgoingConnectionError {
            peer_id: Some(peer_id),
            error,
            ..
        } if peer_id == orchestrator_peer_id => {
            tracing::warn!(
                "[P2P] Outgoing connection to orchestrator failed: {}",
                error
            );
            schedule_bootstrap_redial(*redial_attempt, redial_sleep);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_redial_delay_is_exponential_and_capped() {
        assert_eq!(bootstrap_redial_delay(0), Duration::from_secs(1));
        assert_eq!(bootstrap_redial_delay(1), Duration::from_secs(2));
        assert_eq!(bootstrap_redial_delay(2), Duration::from_secs(4));
        assert_eq!(bootstrap_redial_delay(10), Duration::from_secs(60));
        assert_eq!(bootstrap_redial_delay(100), Duration::from_secs(60));
    }

    // A close is logged with its transport and cause, never the address.
    #[test]
    fn a_close_names_its_transport_and_cause() {
        let addr = |s: &str| s.parse::<Multiaddr>().unwrap();
        assert_eq!(
            transport_of(&addr("/ip4/10.0.0.1/udp/4001/quic-v1")),
            "quic"
        );
        assert_eq!(transport_of(&addr("/ip4/10.0.0.1/tcp/4001")), "tcp");
        assert_eq!(transport_of(&addr("/memory/1")), "other");
        assert_eq!(close_cause(None), "closed");
        let timeout = libp2p::swarm::ConnectionError::KeepAliveTimeout;
        // libp2p's own wording, whatever a release makes it.
        assert_eq!(close_cause(Some(&timeout)), timeout.to_string());
    }
}
