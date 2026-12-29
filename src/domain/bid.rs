use base64::{engine::general_purpose::STANDARD, Engine as _};
use ed25519_dalek::Signer;
use num_bigint::BigInt;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::config::NodeConfig;
use crate::domain::features::{self};
use crate::domain::geo::GeoInfo;
use crate::domain::operator::serialize_operator_bid_payload;
use crate::domain::p2p::TaskAnnouncement;

pub const PROTOCOL_BID: &str = "/wqc/tensor-net/1.0.0";

const NETWORK_MIN_QUBITS: u32 = 10;
const LOTTERY_TIME_WINDOW_SECS: i64 = 10;

#[derive(Serialize)]
pub struct Bid {
    pub task_id: String,
    pub node_id: String,
    pub max_qubit_capability: u32,
    /// χ=128 MPS compact width for scalar slices. Omitted when 0.
    /// Not in `serialize_bid_payload`: that layout has no length prefix, so
    /// appending a field would reject bids from nodes that do not send it.
    /// `signature_v2` covers it when the bid sets capability bit 10.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub max_mps_qubits: u32,
    /// Largest v2 leaf, in gate rows, this node proves. Omitted when 0; signed in
    /// `signature_v2` like `max_mps_qubits`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub sv_max_rows: u64,
    /// Largest χ this node's core runs. Omitted when 0; signed in `signature_v2`.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub max_bond_dim: u32,
    pub current_load_factors: u32,
    pub timestamp: i64,
    pub lottery_attempt: u64,
    #[serde(serialize_with = "serialize_bytes_as_base64")]
    pub signature: Vec<u8>,
    /// Signature over [`serialize_bid_payload_v2`], when the bid sets capability bit 10.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_bytes_as_base64"
    )]
    pub signature_v2: Option<Vec<u8>>,
    #[serde(serialize_with = "serialize_bytes_as_base64")]
    pub lottery_proof: Vec<u8>,
    #[serde(serialize_with = "serialize_stake_as_string")]
    pub stake_amount: BigInt,
    pub supported_features: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<GeoInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator_id: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_bytes_as_base64"
    )]
    pub operator_sig: Option<Vec<u8>>,
    /// Unsigned health snapshot for orchestrator Prometheus aggregation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics_summary: Option<crate::infra::metrics::MetricsSummary>,
}

/// The capability bits this node puts in every bid. Every bid sets bit 10 and
/// signs its capacity fields in `signature_v2`, sets bit 11: the node keeps a
/// dispatch's `deadline_secs`, and sets bit 13: it reads only dispatches with `signature_v2`.
pub fn bid_features(gates: &[String], config: &NodeConfig) -> u32 {
    features::node_features(
        gates,
        config.tn_rates.is_some(),
        features::SvCapability {
            proves: config.sv_max_rows > 0,
            dynamic: config.sv_dynamic,
            state_outputs: config.sv_state_outputs,
            segments: config.sv_segments,
            wide: config.sv_wide,
        },
    ) | features::FEATURE_SIGNED_CAPACITY
        | features::FEATURE_DISPATCH_DEADLINE
        | features::FEATURE_SIGNED_DISPATCH
}

/// Returns true when this node should participate in the bidding round.
///
/// `supported_features` is derived from wqc-core `GET /gates` at node startup.
/// Parent tasks may advertise more qubits than a single node can execute; the orchestrator
/// slices scalar branches down to `max_mps_qubits` and other modes down to `max_qubit_capability`.
pub fn should_bid_on(
    announcement: &TaskAnnouncement,
    config: &NodeConfig,
    supported_features: u32,
) -> bool {
    if (config.max_qubits as u32) < NETWORK_MIN_QUBITS {
        return false;
    }
    if supported_features == 0 {
        return false;
    }
    features::supports_required_features(supported_features, announcement.required_features)
}

/// Builds a signed bid for the orchestrator bid stream.
pub fn build_signed_bid(
    announcement: &TaskAnnouncement,
    config: &NodeConfig,
    current_load: u32,
    supported_features: u32,
    location: Option<GeoInfo>,
    metrics_summary: Option<crate::infra::metrics::MetricsSummary>,
) -> Option<Bid> {
    let operator_id = config.operator_id.clone()?;
    let operator_signing_key = config.operator_signing_key.as_ref()?;

    let (timestamp, lottery_attempt, lottery_proof) = mine_lottery(
        &config.peer_id,
        announcement.nonce,
        announcement.bid_difficulty,
    )?;

    let bid = Bid {
        task_id: announcement.task_id.clone(),
        node_id: config.peer_id.clone(),
        max_qubit_capability: config.max_qubits as u32,
        // The JSON field is u32. max_qubits_from_mps_memory_budget already
        // stops at this cap; a larger configured width uses the same ceiling.
        max_mps_qubits: u32::try_from(config.max_mps_qubits).unwrap_or(u32::MAX),
        sv_max_rows: config.sv_max_rows,
        max_bond_dim: config.max_bond_dim,
        current_load_factors: current_load,
        timestamp,
        lottery_attempt,
        signature: Vec::new(),
        signature_v2: None,
        lottery_proof,
        stake_amount: config.stake_amount.clone(),
        supported_features,
        location,
        operator_id: Some(operator_id.clone()),
        operator_sig: None,
        metrics_summary,
    };

    let payload = serialize_bid_payload(&bid);
    let signature = config.signing_key.sign(&payload).to_bytes().to_vec();
    let signature_v2 = (supported_features & features::FEATURE_SIGNED_CAPACITY != 0).then(|| {
        config
            .signing_key
            .sign(&serialize_bid_payload_v2(&bid))
            .to_bytes()
            .to_vec()
    });

    let operator_payload =
        serialize_operator_bid_payload(&operator_id, &bid.node_id, &bid.task_id, &bid.stake_amount);
    let operator_sig = operator_signing_key
        .sign(&operator_payload)
        .to_bytes()
        .to_vec();

    Some(Bid {
        signature,
        signature_v2,
        operator_sig: Some(operator_sig),
        ..bid
    })
}

/// Mirrors orchestrator `bid.SerializeBidPayload` byte layout exactly.
///
/// All fixed-width integers are big-endian (network byte order).
pub fn serialize_bid_payload(bid: &Bid) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(bid.task_id.as_bytes());
    payload.extend_from_slice(bid.node_id.as_bytes());
    // The capacity fields stay out of this buffer; serialize_bid_payload_v2 appends them.
    payload.extend_from_slice(&bid.max_qubit_capability.to_be_bytes());
    payload.extend_from_slice(&bid.current_load_factors.to_be_bytes());
    payload.extend_from_slice(&bid.timestamp.to_be_bytes());
    payload.extend_from_slice(&bid.lottery_attempt.to_be_bytes());
    payload.extend_from_slice(&bid.lottery_proof);
    payload.extend_from_slice(&bid.supported_features.to_be_bytes());
    payload
}

/// Mirrors orchestrator `bid.SerializeBidPayloadV2`: [`serialize_bid_payload`] followed by
/// `max_mps_qubits` (u32), `sv_max_rows` (u64) and `max_bond_dim` (u32), big-endian.
pub fn serialize_bid_payload_v2(bid: &Bid) -> Vec<u8> {
    let mut payload = serialize_bid_payload(bid);
    payload.extend_from_slice(&bid.max_mps_qubits.to_be_bytes());
    payload.extend_from_slice(&bid.sv_max_rows.to_be_bytes());
    payload.extend_from_slice(&bid.max_bond_dim.to_be_bytes());
    payload
}

fn mine_lottery(node_id: &str, nonce: u64, difficulty: u32) -> Option<(i64, u64, Vec<u8>)> {
    let timestamp = chrono_lottery_timestamp();

    if difficulty == 0 {
        let proof = lottery_hash(node_id, nonce, timestamp, 0);
        return Some((timestamp, 0, proof));
    }

    let deadline =
        std::time::Instant::now() + std::time::Duration::from_secs(LOTTERY_TIME_WINDOW_SECS as u64);
    let mut attempt: u64 = 0;
    while std::time::Instant::now() < deadline {
        let proof = lottery_hash(node_id, nonce, timestamp, attempt);
        if meets_difficulty(&proof, difficulty) {
            return Some((timestamp, attempt, proof));
        }
        attempt = attempt.wrapping_add(1);
    }
    None
}

fn chrono_lottery_timestamp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// SHA256(node_id || nonce_be || timestamp_as_u64_be || attempt_be).
fn lottery_hash(node_id: &str, nonce: u64, timestamp: i64, attempt: u64) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(node_id.as_bytes());
    hasher.update(nonce.to_be_bytes());
    hasher.update((timestamp as u64).to_be_bytes());
    hasher.update(attempt.to_be_bytes());
    hasher.finalize().to_vec()
}

fn meets_difficulty(hash: &[u8], difficulty: u32) -> bool {
    if difficulty == 0 {
        return true;
    }
    if hash.len() < difficulty as usize {
        return false;
    }
    hash[..difficulty as usize].iter().all(|&b| b == 0)
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn serialize_bytes_as_base64<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(&STANDARD.encode(bytes))
}

fn serialize_optional_bytes_as_base64<S>(
    bytes: &Option<Vec<u8>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match bytes {
        Some(value) => serializer.serialize_str(&STANDARD.encode(value)),
        None => serializer.serialize_none(),
    }
}

fn serialize_stake_as_string<S>(value: &BigInt, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(&value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NodeConfig;
    use crate::domain::features::{FEATURE_CUSTOM_UNITARY, FEATURE_STANDARD_GATES};
    use crate::domain::p2p::TaskAnnouncement;
    use ed25519_dalek::SigningKey;

    fn test_config(max_qubits: usize) -> NodeConfig {
        NodeConfig {
            peer_id: "test".to_string(),
            core_url: String::new(),
            max_qubits,
            max_mps_qubits: 0,
            max_memory_gib: 0.0,
            requested_memory_gib: None,
            host_total_memory_bytes: 0,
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
            signing_key: SigningKey::from_bytes(&[0u8; 32]),
            bootstrap_urls: vec![],
            bootstrap_source_url: None,
            bootstrap_peers: vec![],
            p2p_listen_port: 0,
            p2p_idle_timeout_secs: 60,
            http_host: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            http_port: 0,
            database_url: String::new(),
            stake_amount: BigInt::from(0),
            orchestrator_peer_id: None,
            orchestrator_public_key: None,
            operator_id: None,
            operator_signing_key: None,
            challenger: None,
        }
    }

    #[test]
    fn should_bid_when_parent_qubits_exceed_node_cap() {
        let announcement = TaskAnnouncement {
            task_id: "task-30".to_string(),
            global_qubit_count: 30,
            required_features: FEATURE_STANDARD_GATES,
            bid_difficulty: 0,
            required_votes: 1,
            nonce: 1,
            deadline_secs: None,
            work: None,
        };
        assert!(should_bid_on(
            &announcement,
            &test_config(28),
            FEATURE_STANDARD_GATES
        ));
    }

    #[test]
    fn should_not_bid_when_features_unsupported() {
        let announcement = TaskAnnouncement {
            task_id: "task-30".to_string(),
            global_qubit_count: 30,
            required_features: FEATURE_STANDARD_GATES | FEATURE_CUSTOM_UNITARY | (1 << 5),
            bid_difficulty: 0,
            required_votes: 1,
            nonce: 1,
            deadline_secs: None,
            work: None,
        };
        assert!(!should_bid_on(
            &announcement,
            &test_config(28),
            FEATURE_STANDARD_GATES
        ));
    }

    #[test]
    fn should_not_bid_when_core_reports_no_features() {
        let announcement = TaskAnnouncement {
            task_id: "task-30".to_string(),
            global_qubit_count: 30,
            required_features: FEATURE_STANDARD_GATES,
            bid_difficulty: 0,
            required_votes: 1,
            nonce: 1,
            deadline_secs: None,
            work: None,
        };
        assert!(!should_bid_on(&announcement, &test_config(28), 0));
    }

    #[test]
    fn serialize_bid_payload_layout_matches_orchestrator() {
        let supported = FEATURE_STANDARD_GATES | FEATURE_CUSTOM_UNITARY;
        let bid = Bid {
            task_id: "task-a".to_string(),
            node_id: "node-b".to_string(),
            max_qubit_capability: 25,
            max_mps_qubits: 2048,
            // Like max_mps_qubits, only in the v2 payload: the one below has neither.
            sv_max_rows: 1 << 22,
            max_bond_dim: 512,
            current_load_factors: 1,
            timestamp: 1_717_776_000,
            lottery_attempt: 7,
            signature: Vec::new(),
            signature_v2: None,
            lottery_proof: vec![0xAA, 0xBB],
            stake_amount: BigInt::from(50_000),
            supported_features: supported,
            location: None,
            operator_id: None,
            operator_sig: None,
            metrics_summary: None,
        };

        let payload = serialize_bid_payload(&bid);
        let mut expected = Vec::new();
        expected.extend_from_slice(b"task-a");
        expected.extend_from_slice(b"node-b");
        expected.extend_from_slice(&25u32.to_be_bytes());
        expected.extend_from_slice(&1u32.to_be_bytes());
        expected.extend_from_slice(&1_717_776_000i64.to_be_bytes());
        expected.extend_from_slice(&7u64.to_be_bytes());
        expected.extend_from_slice(&[0xAA, 0xBB]);
        expected.extend_from_slice(&supported.to_be_bytes());
        assert_eq!(payload, expected);

        let json = serde_json::to_value(&bid).expect("bid JSON");
        assert_eq!(json["sv_max_rows"], 1 << 22);
        let without = Bid {
            sv_max_rows: 0,
            ..bid
        };
        let json = serde_json::to_value(&without).expect("bid JSON");
        assert!(json.get("sv_max_rows").is_none());
    }

    /// The same bid and bytes as orchestrator `TestSerializeBidPayloadV2Layout`.
    #[test]
    fn serialize_bid_payload_v2_matches_orchestrator() {
        let bid = Bid {
            task_id: "t".to_string(),
            node_id: "n".to_string(),
            max_qubit_capability: 20,
            max_mps_qubits: 1638,
            sv_max_rows: 262_144,
            max_bond_dim: 512,
            current_load_factors: 1,
            timestamp: 2,
            lottery_attempt: 3,
            signature: Vec::new(),
            signature_v2: None,
            lottery_proof: vec![0xAA],
            stake_amount: BigInt::from(0),
            supported_features: crate::domain::features::FEATURE_SIGNED_CAPACITY
                | FEATURE_STANDARD_GATES
                | FEATURE_CUSTOM_UNITARY,
            location: None,
            operator_id: None,
            operator_sig: None,
            metrics_summary: None,
        };
        let hex: String = serialize_bid_payload_v2(&bid)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(
            hex,
            concat!(
                "746e",
                "00000014",
                "00000001",
                "0000000000000002",
                "0000000000000003",
                "aa",
                "00000403",
                "00000666",
                "0000000000040000",
                "00000200"
            )
        );
    }

    #[test]
    fn a_bid_with_bit_10_signs_its_capacity() {
        use ed25519_dalek::Verifier;
        let mut config = test_config(28);
        config.operator_id = Some("op".to_string());
        config.operator_signing_key = Some(SigningKey::from_bytes(&[1u8; 32]));
        config.max_mps_qubits = 1638;
        config.sv_max_rows = 4096;
        config.max_bond_dim = 512;
        let announcement = TaskAnnouncement {
            task_id: "task-cap".to_string(),
            global_qubit_count: 20,
            required_features: FEATURE_STANDARD_GATES,
            bid_difficulty: 0,
            required_votes: 1,
            nonce: 1,
            deadline_secs: None,
            work: None,
        };
        let key = config.signing_key.verifying_key();
        // The bits `bid_client` sends: bits 10, 11 and 13 are always among them.
        let signed = bid_features(&["H".to_string()], &config);
        assert_ne!(signed & crate::domain::features::FEATURE_SIGNED_CAPACITY, 0);
        assert_ne!(
            signed & crate::domain::features::FEATURE_DISPATCH_DEADLINE,
            0
        );
        assert_ne!(
            signed & crate::domain::features::FEATURE_SIGNED_DISPATCH,
            0,
            "the orchestrator sends signature_v2 only to nodes that say they need it"
        );
        let bid = build_signed_bid(&announcement, &config, 0, signed, None, None).expect("bid");
        assert_eq!(bid.max_bond_dim, 512);
        let sig_v2 = ed25519_dalek::Signature::from_slice(bid.signature_v2.as_deref().expect("v2"))
            .expect("signature");
        key.verify(&serialize_bid_payload_v2(&bid), &sig_v2)
            .expect("signature_v2 covers the capacity fields");
        let raised = Bid {
            max_mps_qubits: 1 << 20,
            ..bid
        };
        assert!(key
            .verify(&serialize_bid_payload_v2(&raised), &sig_v2)
            .is_err());

        let unsigned = build_signed_bid(
            &announcement,
            &config,
            0,
            FEATURE_STANDARD_GATES,
            None,
            None,
        )
        .expect("bid");
        assert!(unsigned.signature_v2.is_none());
        let json = serde_json::to_value(&unsigned).expect("bid JSON");
        assert!(json.get("signature_v2").is_none());
        assert_eq!(json["max_bond_dim"], 512);
    }

    #[test]
    fn the_bid_carries_the_bond_limit_core_reports() {
        for (reported, want) in [(128usize, 128u32), (512, 512), (1 << 40, u32::MAX)] {
            let mut config = test_config(28);
            let info: crate::domain::models::CoreSystemInfo =
                serde_json::from_value(serde_json::json!({
                    "system_memory_used_kb": 0,
                    "system_memory_total_kb": 0,
                    "cpu_usage_percent": 0.0,
                    "mps_max_bond_dim": reported,
                }))
                .expect("sysinfo");
            config.apply_core_sysinfo(&info);
            assert_eq!(config.max_bond_dim, want, "core reports χ {reported}");
        }
    }

    /// A bid of the RAM budget free memory leaves advertises less, never more, and drops
    /// the v2 bits when no leaf fits (docs `p2p-protocols.md` §5).
    #[test]
    fn free_memory_lowers_what_a_bid_advertises() {
        const GIB: u64 = 1 << 30;
        let mut config = test_config(28);
        config.host_total_memory_bytes = 32 * GIB;
        let info: crate::domain::models::CoreSystemInfo =
            serde_json::from_value(serde_json::json!({
                "system_memory_used_kb": 0,
                "system_memory_total_kb": 0,
                "cpu_usage_percent": 0.0,
                "mps_max_bond_dim": 128,
                "sv_seconds_per_row": 1e-5,
                "sv_bytes_per_row": 4600,
                "sv_base_bytes": 300_000_000u64,
                "sv_dynamic": true,
                "sv_state_outputs": true,
                "sv_segments": true,
                "sv_max_qubits": 20,
            }))
            .expect("sysinfo");
        config.apply_core_sysinfo(&info);
        assert_eq!(config.ram_budget_bytes(), 30 * GIB);
        let full = (config.max_qubits, config.max_mps_qubits, config.sv_max_rows);
        assert!(full.2 > 0 && config.sv_wide);

        // A budget at or over the configured one changes nothing.
        let same = config.with_ram_budget(64 * GIB);
        assert_eq!(
            (same.max_qubits, same.max_mps_qubits, same.sv_max_rows),
            full
        );

        // 4 GiB free: smaller widths and leaves, the bits kept.
        let small = config.with_ram_budget(4 * GIB);
        assert!(small.max_qubits < full.0 && small.max_mps_qubits < full.1);
        assert!(small.sv_max_rows > 0 && small.sv_max_rows < full.2);
        assert!(small.sv_dynamic && small.sv_state_outputs && small.sv_segments && small.sv_wide);
        let gates = vec!["H".to_string()];
        assert_ne!(
            bid_features(&gates, &small) & features::FEATURE_SV_STARK_V2,
            0
        );

        // Nothing free: no leaf fits, so no v2 bit, and too narrow to bid at all.
        let none = config.with_ram_budget(0);
        assert_eq!(none.sv_max_rows, 0);
        assert!(!(none.sv_dynamic || none.sv_state_outputs || none.sv_segments || none.sv_wide));
        assert_eq!(
            bid_features(&gates, &none) & features::FEATURE_SV_STARK_V2,
            0
        );
        let announcement = TaskAnnouncement {
            task_id: "t".to_string(),
            global_qubit_count: 20,
            required_features: FEATURE_STANDARD_GATES,
            bid_difficulty: 0,
            required_votes: 1,
            nonce: 1,
            deadline_secs: None,
            work: None,
        };
        assert!(!should_bid_on(&announcement, &none, FEATURE_STANDARD_GATES));
    }

    #[test]
    fn lottery_hash_matches_go_golden_vector() {
        let hash = lottery_hash("12D3KooWTest", 42, 1_717_776_000, 0);
        assert_eq!(
            hash,
            [
                0x6e, 0x53, 0xa4, 0x11, 0x24, 0xed, 0x5c, 0xa6, 0xbc, 0x0c, 0x82, 0xb4, 0xd9, 0x27,
                0x12, 0x4a, 0x7f, 0xb6, 0xd0, 0x8f, 0xa4, 0x23, 0xb3, 0xe5, 0x05, 0x08, 0x9c, 0x8a,
                0x8f, 0xa6, 0x65, 0xb2,
            ]
        );
    }
}
