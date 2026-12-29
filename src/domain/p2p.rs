use base64::{engine::general_purpose::STANDARD, Engine as _};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use serde::Deserialize;
use serde_json;

use crate::domain::features::FEATURE_WORK_BUDGET;
use crate::domain::models::{Gate, ObservableSpec, SliceAssignment};

pub const ANNOUNCEMENT_TOPIC: &str = "wqc-global-announcements";
pub const PROTOCOL_ANNOUNCE: &str = "/wqc/task-announce/1.0.0";
pub const PROTOCOL_DISPATCH: &str = "/wqc/tensor-dispatch/1.0.0";

/// TaskAnnouncement mirrors the orchestrator signed gossip payload.
#[derive(Debug, Clone, Deserialize)]
pub struct TaskAnnouncement {
    pub task_id: String,
    pub global_qubit_count: u32,
    pub required_features: u32,
    pub bid_difficulty: u32,
    pub required_votes: u32,
    pub nonce: u64,
    /// Sub-task deadline the orchestrator enforces, from dispatch. Present
    /// with `work` only.
    #[serde(default)]
    pub deadline_secs: Option<u32>,
    /// Planner counts for one sub-task (docs `work-budget.md` §1).
    #[serde(default)]
    pub work: Option<Work>,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq)]
pub struct Work {
    pub traffic_bytes: u64,
    pub flops: u64,
}

#[derive(Debug, Deserialize)]
pub struct TaskAnnouncementMessage {
    pub announcement: TaskAnnouncement,
    pub signature: String,
    /// Covers the v1 layout plus `deadline_secs` and `work`.
    #[serde(default)]
    pub signature_v2: Option<String>,
}

/// SubTask mirrors the orchestrator dispatch payload.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct SubTask {
    pub task_id: String,
    pub parent_task_id: String,
    pub circuit_id: String,
    pub qubit_count: u32,
    pub original_qubit_count: u32,
    pub slice_id: String,
    #[serde(default)]
    pub slice_assignments: Vec<SliceAssignment>,
    #[serde(default)]
    pub circuit: Vec<Gate>,
    pub required_votes: u32,
    #[serde(default)]
    pub mps_max_bond_dim: u32,
    #[serde(default)]
    pub mps_site_order: Vec<u32>,
    /// Gate index of a scalar time split. 0 means one MPS sweep.
    #[serde(default)]
    pub mps_time_split: u32,
    /// Exact tree from the orchestrator. Absent on an MPS dispatch.
    #[serde(default)]
    pub contraction_tree: Option<crate::domain::models::ContractionTreeWire>,
    #[serde(default)]
    pub output_mode: String,
    #[serde(default)]
    pub classical_bit_count: u32,
    #[serde(default)]
    pub shots: u64,
    #[serde(default)]
    pub sample_seed: u64,
    #[serde(default)]
    pub observables: Vec<ObservableSpec>,
    #[serde(default)]
    pub noise_model: Option<crate::domain::models::NoiseModel>,
    #[serde(default)]
    pub security_level: String,
    /// Prove as a v2 (sv-stark) leaf of this many gate rows. 0 means v1.
    #[serde(default)]
    pub sv_leaf_rows: u64,
    /// With `sv_leaf_rows`: the segment of the whole circuit this sub-task proves.
    #[serde(default)]
    pub sv_segment: Option<crate::domain::models::SvSegment>,
    /// Seconds from dispatch after which the orchestrator times this sub-task out, less its
    /// slack. 0 when absent: the orchestrator sends it only to nodes with capability bit 11.
    #[serde(default)]
    pub deadline_secs: u32,
    /// A contraction proof job: the primes of this slice's proof it proves, on the proof tree
    /// in `contraction_tree` (docs `p2p-protocols.md` §6.2). Sent only to nodes with
    /// capability bit 18.
    #[serde(default)]
    pub cproof: Option<CproofDispatch>,
}

/// The `cproof` field of a dispatch: primes `j_first .. j_first + j_count` of `m`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct CproofDispatch {
    pub m: u16,
    pub j_first: u16,
    pub j_count: u16,
}

/// Mirrors orchestrator `bid.SerializeAnnouncementPayload` byte layout exactly.
pub fn serialize_announcement_payload(announcement: &TaskAnnouncement) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(announcement.task_id.as_bytes());
    payload.extend_from_slice(&announcement.global_qubit_count.to_be_bytes());
    payload.extend_from_slice(&announcement.required_features.to_be_bytes());
    payload.extend_from_slice(&announcement.bid_difficulty.to_be_bytes());
    payload.extend_from_slice(&announcement.required_votes.to_be_bytes());
    payload.extend_from_slice(&announcement.nonce.to_be_bytes());
    payload
}

/// The v1 layout followed by `deadline_secs`, `traffic_bytes`, and `flops`
/// (docs `work-budget.md` §3). `None` without `work` or `deadline_secs`.
pub fn serialize_announcement_payload_v2(announcement: &TaskAnnouncement) -> Option<Vec<u8>> {
    let work = announcement.work?;
    let mut payload = serialize_announcement_payload(announcement);
    payload.extend_from_slice(&announcement.deadline_secs?.to_be_bytes());
    payload.extend_from_slice(&work.traffic_bytes.to_be_bytes());
    payload.extend_from_slice(&work.flops.to_be_bytes());
    Some(payload)
}

pub fn parse_signed_announcement(
    payload: &[u8],
    orchestrator_public_key_b64: &str,
) -> Result<TaskAnnouncement, String> {
    let message: TaskAnnouncementMessage =
        serde_json::from_slice(payload).map_err(|e| format!("invalid announcement JSON: {e}"))?;
    verify_announcement_message(&message, orchestrator_public_key_b64)?;
    Ok(message.announcement)
}

pub fn verify_announcement_message(
    message: &TaskAnnouncementMessage,
    orchestrator_public_key_b64: &str,
) -> Result<(), String> {
    // Bit 4 means the task has work. The v1 signature does not cover `work`,
    // so a relay could strip it; such an announcement is dropped.
    if message.announcement.required_features & FEATURE_WORK_BUDGET != 0
        && (message.announcement.work.is_none() || message.announcement.deadline_secs.is_none())
    {
        return Err("announcement asks for the work budget without work".to_string());
    }
    // `work` is trusted only under the v2 signature, which also covers every
    // v1 field.
    if message.announcement.work.is_some() {
        let signed_payload = serialize_announcement_payload_v2(&message.announcement)
            .ok_or_else(|| "announcement work has no deadline".to_string())?;
        let signature = message
            .signature_v2
            .as_deref()
            .ok_or_else(|| "announcement work is not signed".to_string())?;
        return verify_orchestrator_signature(
            &signed_payload,
            signature,
            orchestrator_public_key_b64,
            "announcement v2",
        );
    }
    let signed_payload = serialize_announcement_payload(&message.announcement);
    verify_orchestrator_signature(
        &signed_payload,
        &message.signature,
        orchestrator_public_key_b64,
        "announcement",
    )
}

#[derive(Debug, Deserialize)]
pub struct TaskDispatchMessage {
    pub sub_task: SubTask,
    /// Over [`serialize_dispatch_payload_v2`]. The orchestrator sends it to nodes whose bid
    /// carries [`crate::domain::features::FEATURE_SIGNED_DISPATCH`]; this node refuses a
    /// dispatch without it. The v1 `signature` beside it is not read: its layout leaves out
    /// `noise_model` and does not mark which optional fields are present.
    #[serde(default)]
    pub signature_v2: Option<String>,
}

/// Starts every v2 dispatch payload.
const DISPATCH_V2_DOMAIN: &[u8] = b"wqc-dispatch-v2";

/// Mirrors orchestrator `task.SerializeDispatchPayloadV2` (docs `p2p-protocols.md` §3.2):
/// every string has a u32 big-endian length, every optional field a presence byte, and the
/// fields whose zero means none are always written, so the bytes read only one way.
/// `measurement_spec_hash` and `sv_leaf_qubits` are not in it; this node does not read them.
pub fn serialize_dispatch_payload_v2(sub_task: &SubTask) -> Result<Vec<u8>, String> {
    fn bytes(payload: &mut Vec<u8>, b: &[u8]) {
        payload.extend_from_slice(&(b.len() as u32).to_be_bytes());
        payload.extend_from_slice(b);
    }
    let mut payload = DISPATCH_V2_DOMAIN.to_vec();
    bytes(&mut payload, sub_task.task_id.as_bytes());
    bytes(&mut payload, sub_task.parent_task_id.as_bytes());
    bytes(&mut payload, sub_task.circuit_id.as_bytes());
    bytes(&mut payload, sub_task.slice_id.as_bytes());
    payload.extend_from_slice(&sub_task.qubit_count.to_be_bytes());
    payload.extend_from_slice(&sub_task.original_qubit_count.to_be_bytes());
    payload.extend_from_slice(&sub_task.required_votes.to_be_bytes());

    let assignments = &sub_task.slice_assignments;
    payload.extend_from_slice(&(assignments.len() as u32).to_be_bytes());
    for assignment in assignments {
        bytes(&mut payload, assignment.edge_id.as_bytes());
        payload.push(assignment.value);
    }

    bytes(&mut payload, &circuit_signing_json(&sub_task.circuit)?);
    payload.extend_from_slice(&sub_task.mps_max_bond_dim.to_be_bytes());
    bytes(&mut payload, sub_task.output_mode.as_bytes());
    payload.extend_from_slice(&sub_task.shots.to_be_bytes());
    payload.extend_from_slice(&sub_task.classical_bit_count.to_be_bytes());
    payload.extend_from_slice(&sub_task.sample_seed.to_be_bytes());
    bytes(
        &mut payload,
        format_observables_wire_json(&sub_task.observables).as_bytes(),
    );

    let site_order = &sub_task.mps_site_order;
    payload.extend_from_slice(&(site_order.len() as u32).to_be_bytes());
    for q in site_order {
        payload.extend_from_slice(&q.to_be_bytes());
    }
    bytes(&mut payload, sub_task.security_level.as_bytes());
    payload.extend_from_slice(&sub_task.mps_time_split.to_be_bytes());

    match &sub_task.contraction_tree {
        None => payload.push(0),
        Some(tree) => {
            let tree_json = serde_json::to_vec(tree)
                .map_err(|e| format!("marshal contraction tree for dispatch signing: {e}"))?;
            payload.push(1);
            bytes(&mut payload, &tree_json);
        }
    }

    payload.extend_from_slice(&sub_task.sv_leaf_rows.to_be_bytes());
    match &sub_task.sv_segment {
        None => payload.push(0),
        Some(seg) => {
            payload.push(1);
            payload.extend_from_slice(&(seg.cuts.len() as u32).to_be_bytes());
            for c in &seg.cuts {
                payload.extend_from_slice(&c.to_be_bytes());
            }
            payload.extend_from_slice(&seg.index.to_be_bytes());
        }
    }
    payload.extend_from_slice(&sub_task.deadline_secs.to_be_bytes());

    match &sub_task.noise_model {
        None => payload.push(0),
        Some(noise) => {
            payload.push(1);
            let flags = u8::from(noise.depolarizing_p.is_some())
                | (u8::from(noise.readout_error.is_some()) << 1);
            payload.push(flags);
            for p in [noise.depolarizing_p, noise.readout_error]
                .into_iter()
                .flatten()
            {
                payload.extend_from_slice(&p.to_bits().to_be_bytes());
            }
        }
    }

    // Omitted when absent, so every other dispatch keeps its bytes.
    if let Some(job) = &sub_task.cproof {
        payload.push(1);
        payload.extend_from_slice(&job.m.to_be_bytes());
        payload.extend_from_slice(&job.j_first.to_be_bytes());
        payload.extend_from_slice(&job.j_count.to_be_bytes());
    }

    Ok(payload)
}

/// Circuit JSON as the orchestrator signs it: `[{"type":…,"params":…}]` with
/// numbers and strings written the way Go `encoding/json` writes them.
fn circuit_signing_json(circuit: &[Gate]) -> Result<Vec<u8>, String> {
    let mut out = String::from("[");
    for (i, gate) in circuit.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(r#"{"type":"#);
        write_go_json_string(&mut out, &gate.r#type);
        out.push_str(r#","params":"#);
        write_go_json_value(&mut out, &gate.params)?;
        out.push('}');
    }
    out.push(']');
    Ok(out.into_bytes())
}

/// Go decodes params into `any`, so every number is a float64 and object keys
/// come out sorted. serde_json's default map is sorted the same way.
fn write_go_json_value(out: &mut String, value: &serde_json::Value) -> Result<(), String> {
    use serde_json::Value;
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => match n.as_f64() {
            Some(f) => out.push_str(&go_json_float(f)),
            None => return Err(format!("circuit number {n} is not a float64")),
        },
        Value::String(text) => write_go_json_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_go_json_value(out, item)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (i, (key, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_go_json_string(out, key);
                out.push(':');
                write_go_json_value(out, item)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// Go `encoding/json` string with HTML escaping: `<`, `>`, `&`, U+2028 and
/// U+2029 become `\u` escapes; `\b \f \n \r \t` keep their short form.
fn write_go_json_string(out: &mut String, text: &str) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", ch as u32));
            }
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Go `encoding/json` float64. Ryu picks the shortest digits with the same
/// tie rule as Go (Rust's Display rounds ties away from zero, so
/// 1533979136307259.25 would end in 3 instead of Go's 2). The layout follows
/// Go: plain decimal unless |f| < 1e-6 or |f| >= 1e21, then `1e-7` / `1e+21`.
fn go_json_float(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    let mut buffer = ryu::Buffer::new();
    let (sign, digits, exp) = decimal_digits(buffer.format_finite(f));
    let abs = f.abs();
    let body = if (1e-6..1e21).contains(&abs) {
        plain_decimal(&digits, exp)
    } else {
        let mantissa = match digits.len() {
            1 => digits.clone(),
            _ => format!("{}.{}", &digits[..1], &digits[1..]),
        };
        if exp < 0 {
            format!("{mantissa}e-{}", -exp)
        } else {
            format!("{mantissa}e+{exp:02}")
        }
    };
    format!("{sign}{body}")
}

/// Splits ryu output (`1.15`, `1e20`, `2.4e-6`) into sign, significant
/// digits without leading or trailing zeros, and the exponent of the first
/// digit, so the value is `d.ddd × 10^exp`.
fn decimal_digits(text: &str) -> (&'static str, String, i32) {
    let (sign, text) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text),
    };
    let (mantissa, exp_part) = text.split_once('e').unwrap_or((text, "0"));
    let exp_part: i32 = exp_part.parse().unwrap_or(0);
    let point = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let all: String = mantissa.chars().filter(|c| *c != '.').collect();
    let leading = all.len() - all.trim_start_matches('0').len();
    let digits = all
        .trim_start_matches('0')
        .trim_end_matches('0')
        .to_string();
    (sign, digits, point - 1 - leading as i32 + exp_part)
}

/// `d.ddd × 10^exp` written without an exponent.
fn plain_decimal(digits: &str, exp: i32) -> String {
    if exp < 0 {
        let zeros = "0".repeat((-exp - 1) as usize);
        return format!("0.{zeros}{digits}");
    }
    let int_len = exp as usize + 1;
    if digits.len() <= int_len {
        format!("{digits}{}", "0".repeat(int_len - digits.len()))
    } else {
        format!("{}.{}", &digits[..int_len], &digits[int_len..])
    }
}

/// Canonical observables JSON for dispatch signing (matches orchestrator `FormatObservablesWireJSON`).
fn format_observables_wire_json(observables: &[ObservableSpec]) -> String {
    if observables.is_empty() {
        return "[]".to_string();
    }
    let inner = format_observable_spec_json(observables);
    // Strip `{"observables":` prefix and trailing `}`.
    inner
        .strip_prefix(r#"{"observables":"#)
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(&inner)
        .to_string()
}

fn format_observable_spec_json(observables: &[ObservableSpec]) -> String {
    let mut sorted: Vec<&ObservableSpec> = observables.iter().collect();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));

    let mut obs_parts = Vec::new();
    for obs in sorted {
        let mut terms = obs.terms.clone();
        terms.sort_by(|a, b| a.label.cmp(&b.label));
        let term_parts: Vec<String> = terms
            .iter()
            .map(|t| {
                format!(
                    r#"{{"coeff":{},"label":"{}"}}"#,
                    format_complex_coeff_json(&t.coeff),
                    t.label
                )
            })
            .collect();
        obs_parts.push(format!(
            r#"{{"id":"{}","terms":[{}]}}"#,
            obs.id,
            term_parts.join(",")
        ));
    }
    format!(r#"{{"observables":[{}]}}"#, obs_parts.join(","))
}

fn format_complex_coeff_json(coeff: &crate::domain::models::ComplexCoeff) -> String {
    format!(
        r#"{{"imag":{},"real":{}}}"#,
        format_go_float(coeff.imag),
        format_go_float(coeff.real)
    )
}

fn format_go_float(val: f64) -> String {
    if val == (val as i64) as f64 {
        format!("{:.1}", val)
    } else {
        format!("{val}")
    }
}

pub fn verify_dispatch_signature(
    message: &TaskDispatchMessage,
    orchestrator_public_key_b64: &str,
) -> Result<(), String> {
    let signature = message
        .signature_v2
        .as_deref()
        .ok_or_else(|| "dispatch has no signature_v2".to_string())?;
    let payload = serialize_dispatch_payload_v2(&message.sub_task)?;
    verify_orchestrator_signature(
        &payload,
        signature,
        orchestrator_public_key_b64,
        "dispatch v2",
    )
}

pub(crate) fn verify_orchestrator_signature(
    payload: &[u8],
    signature_b64: &str,
    orchestrator_public_key_b64: &str,
    label: &str,
) -> Result<(), String> {
    let signature_bytes = STANDARD
        .decode(signature_b64.trim())
        .map_err(|e| format!("invalid {label} signature base64: {e}"))?;
    let signature = Signature::from_slice(&signature_bytes)
        .map_err(|e| format!("invalid {label} signature bytes: {e}"))?;

    let public_key_bytes = STANDARD
        .decode(orchestrator_public_key_b64.trim())
        .map_err(|e| format!("invalid orchestrator public key base64: {e}"))?;
    let verifying_key = VerifyingKey::from_bytes(
        public_key_bytes
            .as_slice()
            .try_into()
            .map_err(|_| "orchestrator public key must be 32 bytes".to_string())?,
    )
    .map_err(|e| format!("invalid orchestrator public key: {e}"))?;

    verifying_key
        .verify(payload, &signature)
        .map_err(|_| format!("{label} signature verification failed"))
}

impl SubTask {
    pub fn into_compute_request(self, peer_id: &str) -> crate::domain::models::ComputeRequest {
        let cproof = self.cproof.map(|job| crate::domain::models::CproofRequest {
            task_id: self.parent_task_id.clone(),
            m: job.m,
            j_first: job.j_first,
            j_count: job.j_count,
        });
        crate::domain::models::ComputeRequest {
            task_id: self.task_id,
            parent_task_id: Some(self.parent_task_id),
            circuit_id: self.circuit_id,
            node_id: Some(peer_id.to_string()),
            qubit_count: self.qubit_count as usize,
            original_qubit_count: self.original_qubit_count as usize,
            slice_id: self.slice_id,
            slice_assignments: self.slice_assignments,
            circuit: self.circuit,
            required_votes: Some(self.required_votes),
            mps_max_bond_dim: if self.mps_max_bond_dim > 0 {
                Some(self.mps_max_bond_dim as usize)
            } else {
                None
            },
            mps_site_order: if self.mps_site_order.is_empty() {
                None
            } else {
                Some(self.mps_site_order.iter().map(|&q| q as usize).collect())
            },
            mps_time_split: if self.mps_time_split > 0 {
                Some(self.mps_time_split as usize)
            } else {
                None
            },
            contraction_tree: self.contraction_tree,
            output_mode: self.output_mode.clone(),
            classical_bit_count: if self.classical_bit_count > 0 {
                Some(self.classical_bit_count)
            } else {
                None
            },
            shots: if self.shots > 0 {
                Some(self.shots)
            } else {
                None
            },
            sample_seed: if self.sample_seed > 0 {
                Some(self.sample_seed)
            } else {
                None
            },
            observables: self.observables,
            noise_model: self.noise_model,
            security_level: self.security_level,
            sv_leaf_rows: (self.sv_leaf_rows > 0).then_some(self.sv_leaf_rows),
            sv_segment: self.sv_segment,
            cproof,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::models::Gate;
    use crate::domain::models::{ContractNodeWire, ContractionTreeWire, TensorRefWire};

    #[test]
    fn serialize_announcement_payload_layout_matches_orchestrator() {
        let announcement = TaskAnnouncement {
            task_id: "task-parent-1".to_string(),
            global_qubit_count: 30,
            required_features: 3,
            bid_difficulty: 2,
            required_votes: 2,
            nonce: 42,
            deadline_secs: None,
            work: None,
        };

        let payload = serialize_announcement_payload(&announcement);
        let mut expected = Vec::new();
        expected.extend_from_slice(b"task-parent-1");
        expected.extend_from_slice(&30u32.to_be_bytes());
        expected.extend_from_slice(&3u32.to_be_bytes());
        expected.extend_from_slice(&2u32.to_be_bytes());
        expected.extend_from_slice(&2u32.to_be_bytes());
        expected.extend_from_slice(&42u64.to_be_bytes());
        assert_eq!(payload, expected);
    }

    const GOLDEN_V2: &str = "74000000640000001b000000010000000200000000000000090000012c000001000000000000000008d8f9fc00";

    #[test]
    fn announcement_work_needs_the_v2_signature() {
        use ed25519_dalek::{Signer, SigningKey};
        let key = SigningKey::from_bytes(&[7u8; 32]);
        let public = STANDARD.encode(key.verifying_key().to_bytes());
        let sign = |bytes: &[u8]| STANDARD.encode(key.sign(bytes).to_bytes());
        let announcement = TaskAnnouncement {
            task_id: "t".to_string(),
            global_qubit_count: 100,
            required_features: 27,
            bid_difficulty: 1,
            required_votes: 2,
            nonce: 9,
            deadline_secs: Some(300),
            work: Some(Work {
                traffic_bytes: 1 << 40,
                flops: 38_000_000_000,
            }),
        };
        let v1 = sign(&serialize_announcement_payload(&announcement));
        let v2 = sign(&serialize_announcement_payload_v2(&announcement).unwrap());
        let message =
            |announcement: TaskAnnouncement, v2: Option<String>| TaskAnnouncementMessage {
                announcement,
                signature: v1.clone(),
                signature_v2: v2,
            };

        // The v2 layout appends deadline, traffic, and flops, big-endian. The
        // orchestrator's TestSerializeAnnouncementPayloadV2AppendsWork checks
        // the same bytes.
        let expected: Vec<u8> = (0..GOLDEN_V2.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&GOLDEN_V2[i..i + 2], 16).unwrap())
            .collect();
        assert_eq!(
            serialize_announcement_payload_v2(&announcement).unwrap(),
            expected
        );

        assert!(verify_announcement_message(
            &message(announcement.clone(), Some(v2.clone())),
            &public
        )
        .is_ok());
        // v1 alone does not vouch for work.
        let err =
            verify_announcement_message(&message(announcement.clone(), None), &public).unwrap_err();
        assert!(err.contains("not signed"), "{err}");
        // A changed work count fails.
        let mut lighter = announcement.clone();
        lighter.work = Some(Work {
            traffic_bytes: 1,
            flops: 1,
        });
        assert!(verify_announcement_message(&message(lighter, Some(v2)), &public).is_err());
        // Stripping work and signature_v2 leaves a valid v1 signature, but
        // bit 4 says work belongs there.
        let mut stripped = announcement.clone();
        stripped.work = None;
        stripped.deadline_secs = None;
        let err = verify_announcement_message(&message(stripped, None), &public).unwrap_err();
        assert!(err.contains("without work"), "{err}");
        // Without work or bit 4, v1 is checked as before.
        let mut plain = announcement;
        plain.work = None;
        plain.deadline_secs = None;
        plain.required_features &= !FEATURE_WORK_BUDGET;
        let v1_plain = sign(&serialize_announcement_payload(&plain));
        let ok = TaskAnnouncementMessage {
            announcement: plain,
            signature: v1_plain,
            signature_v2: None,
        };
        assert!(verify_announcement_message(&ok, &public).is_ok());
    }

    #[test]
    fn go_json_float_matches_go_encoding_json() {
        // Expected strings are Go `json.Marshal(float64)` output.
        let cases: &[(f64, &str)] = &[
            (1.1500000000000001, "1.1500000000000001"),
            (-0.41000000000000003, "-0.41000000000000003"),
            (2.4082865570993347e-6, "0.0000024082865570993347"),
            (1e-6, "0.000001"),
            (1e-7, "1e-7"),
            (5e-324, "5e-324"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (1.5e300, "1.5e+300"),
            (-0.0, "-0"),
            (std::f64::consts::FRAC_PI_8, "0.39269908169872414"),
            (3.0, "3"),
            // 1533979136307259.25 is exact and halfway between two shortest
            // forms; Go keeps the even digit. Built from parts because the
            // literal trips clippy::excessive_precision.
            (1_533_979_136_307_259.0 + 0.25, "1533979136307259.2"),
            (-(1_533_979_136_307_259.0 + 0.25), "-1533979136307259.2"),
            (123456789012345680000.0, "123456789012345680000"),
            (1.5e-300, "1.5e-300"),
        ];
        for (value, expected) in cases {
            assert_eq!(go_json_float(*value), *expected, "value {value:e}");
        }
    }

    #[test]
    fn circuit_signing_json_keeps_the_orchestrator_bytes() {
        // Without float_roundtrip, 1.1500000000000001 parsed as 1.15 and the
        // signature over this circuit failed on every node.
        let signed = concat!(
            r#"[{"type":"RY","params":[17,1.1500000000000001]},"#,
            r#"{"type":"RZ","params":[0,0.0000024082865570993347]},"#,
            r#"{"type":"MEASURE","params":{"cbit":0,"qubit":1}},"#,
            r#"{"type":"IF","params":{"cbit":2,"gate":{"params":[0],"type":"X"},"value":1}},"#,
            r#"{"type":"H","params":[3]}]"#,
        );
        let circuit: Vec<Gate> = serde_json::from_str(signed).expect("parse circuit");
        let bytes = circuit_signing_json(&circuit).expect("signing json");
        assert_eq!(String::from_utf8(bytes).unwrap(), signed);
        // The canonical form the orchestrator dispatches: one operand as a bare value.
        let canonical = concat!(
            r#"[{"type":"H","params":0},{"type":"X","params":2},"#,
            r#"{"type":"IF","params":{"cbit":0,"gate":{"params":1,"type":"X"},"value":1}}]"#,
        );
        let circuit: Vec<Gate> = serde_json::from_str(canonical).expect("parse circuit");
        let bytes = circuit_signing_json(&circuit).expect("signing json");
        assert_eq!(String::from_utf8(bytes).unwrap(), canonical);
    }

    #[test]
    fn go_json_string_matches_go_encoding_json() {
        // Expected string is Go 1.26 `json.Marshal` output.
        let mut out = String::new();
        write_go_json_string(
            &mut out,
            "a<b>&c\u{8}\u{c}\n\r\t\u{1}\u{1f}\"\\ \u{2028}\u{2029} 日本",
        );
        assert_eq!(
            out,
            r#""a\u003cb\u003e\u0026c\b\f\n\r\t\u0001\u001f\"\\ \u2028\u2029 日本""#
        );
    }

    #[test]
    fn into_compute_request_maps_time_split_zero_to_none() {
        let req = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 2,
            original_qubit_count: 2,
            slice_id: "0".into(),
            mps_time_split: 0,
            ..Default::default()
        }
        .into_compute_request("peer");
        assert_eq!(req.mps_time_split, None);
    }

    #[test]
    fn into_compute_request_maps_time_split_to_some() {
        let req = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 2,
            original_qubit_count: 2,
            slice_id: "0".into(),
            mps_time_split: 196,
            ..Default::default()
        }
        .into_compute_request("peer");
        assert_eq!(req.mps_time_split, Some(196));
    }

    #[test]
    fn sub_task_json_reads_with_and_without_time_split() {
        let bare: SubTask = serde_json::from_str(
            r#"{"task_id":"s","parent_task_id":"p","circuit_id":"c","qubit_count":2,"original_qubit_count":2,"slice_id":"0","required_votes":1}"#,
        )
        .expect("bare");
        assert_eq!(bare.mps_time_split, 0);

        let split: SubTask = serde_json::from_str(
            r#"{"task_id":"s","parent_task_id":"p","circuit_id":"c","qubit_count":2,"original_qubit_count":2,"slice_id":"0","required_votes":1,"mps_time_split":196}"#,
        )
        .expect("split");
        assert_eq!(split.mps_time_split, 196);
    }

    #[test]
    fn dispatch_v2_marks_the_tree() {
        let bare = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 1,
            original_qubit_count: 1,
            slice_id: "0".into(),
            ..Default::default()
        };
        let plain = serialize_dispatch_payload_v2(&bare).expect("plain");
        let tree_json =
            r#"{"nodes":[{"op":"contract","left":{"ket0":0},"right":{"gate":0}}],"peak_bytes":32}"#;
        let with_tree = SubTask {
            contraction_tree: Some(ContractionTreeWire {
                kind: None,
                nodes: vec![ContractNodeWire {
                    op: "contract".into(),
                    left: TensorRefWire {
                        ket0: Some(0),
                        ..Default::default()
                    },
                    right: TensorRefWire {
                        gate: Some(0),
                        ..Default::default()
                    },
                }],
                peak_bytes: 32,
                sliced: Vec::new(),
            }),
            ..bare
        };
        let signed = serialize_dispatch_payload_v2(&with_tree).expect("tree");
        assert_eq!(signed.len(), plain.len() + 4 + tree_json.len());
        let json = serde_json::to_vec(with_tree.contraction_tree.as_ref().unwrap()).unwrap();
        assert_eq!(json, tree_json.as_bytes());
        assert!(contains(&signed, &marked(&json)));
        let forwarded = with_tree.into_compute_request("peer");
        assert_eq!(
            forwarded.contraction_tree.unwrap().nodes.len(),
            1,
            "the node forwards the orchestrator's tree"
        );
    }

    /// The orchestrator's network tree for one `H`
    /// (`TestSerializeDispatchPayloadSignsTheNetworkTreeJSON`). The node must
    /// re-encode it byte for byte, or the signature over it fails.
    #[test]
    fn network_tree_round_trips_byte_for_byte() {
        let tree_json = r#"{"kind":"network","nodes":[{"op":"contract","left":{"ket0":0},"right":{"gate":0}},{"op":"contract","left":{"bra0":0},"right":{"node":0}}],"peak_bytes":128}"#;
        let tree: ContractionTreeWire = serde_json::from_str(tree_json).expect("parse");
        assert_eq!(tree.kind.as_deref(), Some("network"));
        assert_eq!(tree.nodes[1].left.bra0, Some(0));
        assert_eq!(serde_json::to_string(&tree).unwrap(), tree_json);

        let sub = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 1,
            original_qubit_count: 1,
            slice_id: "0".into(),
            contraction_tree: Some(tree),
            ..Default::default()
        };
        let signed = serialize_dispatch_payload_v2(&sub).expect("tree");
        assert!(contains(&signed, &marked(tree_json.as_bytes())));
        let forwarded = sub.into_compute_request("peer");
        let body = serde_json::to_value(&forwarded).expect("request");
        assert_eq!(body["contraction_tree"]["kind"], "network");
        assert_eq!(body["contraction_tree"]["nodes"][1]["left"]["bra0"], 0);
    }

    /// A sliced network tree lists its edges after `peak_bytes`, the order the
    /// orchestrator signs, and the node forwards them to its core.
    #[test]
    fn sliced_network_tree_round_trips_byte_for_byte() {
        let tree_json = r#"{"kind":"network","nodes":[{"op":"contract","left":{"ket0":0},"right":{"gate":0}},{"op":"contract","left":{"bra0":0},"right":{"node":0}}],"peak_bytes":64,"sliced":[1]}"#;
        let tree: ContractionTreeWire = serde_json::from_str(tree_json).expect("parse");
        assert_eq!(tree.sliced, vec![1]);
        assert_eq!(serde_json::to_string(&tree).unwrap(), tree_json);

        let sub = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 1,
            original_qubit_count: 1,
            slice_id: "0".into(),
            contraction_tree: Some(tree),
            ..Default::default()
        };
        let signed = serialize_dispatch_payload_v2(&sub).expect("tree");
        assert!(contains(&signed, &marked(tree_json.as_bytes())));
        let body = serde_json::to_value(sub.into_compute_request("peer")).expect("request");
        assert_eq!(body["contraction_tree"]["sliced"], serde_json::json!([1]));
    }

    #[test]
    fn gate_halves_round_trip_byte_for_byte() {
        // The orchestrator's TestSerializeDispatchPayloadSignsGateHalves text.
        let tree_json = r#"{"kind":"network","nodes":[{"op":"contract","left":{"control":0},"right":{"target":0}},{"op":"contract","left":{"node":0},"right":{"node":0}}],"peak_bytes":384}"#;
        let tree: ContractionTreeWire = serde_json::from_str(tree_json).expect("parse");
        assert_eq!(tree.nodes[0].left.control, Some(0));
        assert_eq!(tree.nodes[0].right.target, Some(0));
        assert_eq!(serde_json::to_string(&tree).unwrap(), tree_json);
        let sub = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 2,
            original_qubit_count: 2,
            slice_id: "0".into(),
            contraction_tree: Some(tree),
            ..Default::default()
        };
        let signed = serialize_dispatch_payload_v2(&sub).expect("tree");
        assert!(contains(&signed, &marked(tree_json.as_bytes())));
        let body = serde_json::to_value(sub.into_compute_request("peer")).expect("request");
        assert_eq!(body["contraction_tree"]["nodes"][0]["left"]["control"], 0);
        assert_eq!(body["contraction_tree"]["nodes"][0]["right"]["target"], 0);
    }

    #[test]
    fn dispatch_v2_signs_the_leaf_rows_and_segment() {
        let base = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            qubit_count: 2,
            original_qubit_count: 2,
            slice_id: "0".into(),
            circuit: vec![
                Gate {
                    r#type: "H".into(),
                    params: serde_json::json!(0),
                },
                Gate {
                    r#type: "MEASURE".into(),
                    params: serde_json::json!({"qubit": 0, "cbit": 0}),
                },
            ],
            required_votes: 1,
            output_mode: "sample_counts".into(),
            shots: 64,
            classical_bit_count: 1,
            ..Default::default()
        };
        let plain = serialize_dispatch_payload_v2(&base).expect("plain");
        let v2 = SubTask {
            sv_leaf_rows: 1 << 20,
            ..base
        };
        let signed = serialize_dispatch_payload_v2(&v2).expect("v2");
        assert_eq!(signed.len(), plain.len());
        // The rows, then no segment.
        assert!(contains(&signed, &[0, 0, 0, 0, 0, 0x10, 0, 0, 0]));

        let req = v2.clone().into_compute_request("peer");
        assert_eq!(req.sv_leaf_rows, Some(1 << 20));
        let body = serde_json::to_value(&req).expect("request");
        assert_eq!(body["sv_leaf_rows"], 1 << 20);
        assert!(
            body.get("sv_segment").is_none(),
            "no segment on an uncut leaf"
        );

        // A segment is marked present, then its cut count, each cut and the index, and is
        // forwarded to core as it came.
        let seg = SubTask {
            sv_segment: Some(crate::domain::models::SvSegment {
                cuts: vec![3, 9],
                index: 1,
            }),
            ..v2
        };
        let signed_seg = serialize_dispatch_payload_v2(&seg).expect("segment");
        assert_eq!(signed_seg.len(), signed.len() + 16);
        assert!(contains(
            &signed_seg,
            &[0, 0x10, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 9, 0, 0, 0, 1]
        ));
        let body = serde_json::to_value(seg.into_compute_request("peer")).expect("request");
        assert_eq!(
            body["sv_segment"],
            serde_json::json!({"cuts": [3, 9], "index": 1})
        );
    }

    #[test]
    fn a_v1_dispatch_forwards_no_sv_leaf_rows() {
        let sub: SubTask = serde_json::from_str(
            r#"{"task_id":"s","parent_task_id":"p","circuit_id":"c","qubit_count":2,"original_qubit_count":2,"slice_id":"0","required_votes":1}"#,
        )
        .expect("bare");
        assert_eq!(sub.sv_leaf_rows, 0);
        let body = serde_json::to_value(sub.into_compute_request("peer")).expect("request");
        assert!(body.get("sv_leaf_rows").is_none());
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// A present optional field: 1, its u32 big-endian length, its bytes.
    fn marked(json: &[u8]) -> Vec<u8> {
        let mut out = vec![1u8];
        out.extend_from_slice(&(json.len() as u32).to_be_bytes());
        out.extend_from_slice(json);
        out
    }

    /// The orchestrator's `dispatchV2Fixture` (`TestSerializeDispatchPayloadV2GoldenVector`):
    /// every field the v2 layout covers, read from the same JSON, must give the same bytes.
    const DISPATCH_V2_FIXTURE: &str = concat!(
        r#"{"task_id":"sub-1","parent_task_id":"parent-1","circuit_id":"c0ffee","#,
        r#""qubit_count":3,"original_qubit_count":4,"slice_id":"02","#,
        r#""slice_assignments":[{"edge_id":"e_0","value":1},{"edge_id":"e_12","value":0}],"#,
        r#""circuit":[{"type":"H","params":[0]},{"type":"RY","params":[1,1.1500000000000001]},{"type":"CNOT","params":[0,1]}],"#,
        r#""required_votes":2,"mps_max_bond_dim":64,"mps_time_split":2,"mps_site_order":[2,0,1],"#,
        r#""output_mode":"sample_counts","classical_bit_count":3,"shots":1024,"sample_seed":987654321,"#,
        r#""measurement_spec_hash":"ab","#,
        r#""observables":[{"id":"z0","terms":[{"label":"Z","coeff":{"real":0.5,"imag":-0.000001}}]}],"#,
        r#""noise_model":{"depolarizing_p":0.001,"readout_error":0.02},"security_level":"high","#,
        r#""contraction_tree":{"kind":"network","nodes":[{"op":"contract","left":{"ket0":0},"right":{"gate":0}},"#,
        r#"{"op":"contract","left":{"control":1},"right":{"target":1}},{"op":"contract","left":{"bra0":0},"right":{"node":0}}],"peak_bytes":384},"#,
        r#""sv_leaf_rows":4096,"sv_segment":{"cuts":[1],"index":1},"sv_leaf_qubits":3,"deadline_secs":120}"#
    );
    const DISPATCH_V2_FIXTURE_SHA256: &str =
        "a2e3e301e34f155a0fcf7b02c6995d43af15a3adae94d644f5e931cf3074ae29";

    #[test]
    fn dispatch_v2_golden() {
        use sha2::{Digest, Sha256};
        let sub: SubTask = serde_json::from_str(DISPATCH_V2_FIXTURE).expect("fixture");
        let payload = serialize_dispatch_payload_v2(&sub).expect("serialize");
        assert_eq!(
            hex::encode(Sha256::digest(&payload)),
            DISPATCH_V2_FIXTURE_SHA256,
            "payload {}",
            hex::encode(&payload)
        );
    }

    /// The orchestrator's `TestSerializeDispatchPayloadV2Layout`.
    #[test]
    fn dispatch_v2_layout() {
        let sub = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            slice_id: "0".into(),
            qubit_count: 1,
            original_qubit_count: 1,
            required_votes: 1,
            circuit: vec![Gate {
                r#type: "H".into(),
                params: serde_json::json!([0]),
            }],
            noise_model: Some(crate::domain::models::NoiseModel {
                depolarizing_p: None,
                readout_error: Some(0.25),
            }),
            ..Default::default()
        };
        let mut want = b"wqc-dispatch-v2".to_vec();
        for text in ["s", "p", "c", "0"] {
            want.extend_from_slice(&(text.len() as u32).to_be_bytes());
            want.extend_from_slice(text.as_bytes());
        }
        for n in [1u32, 1, 1, 0] {
            want.extend_from_slice(&n.to_be_bytes());
        }
        let circuit = br#"[{"type":"H","params":[0]}]"#;
        want.extend_from_slice(&(circuit.len() as u32).to_be_bytes());
        want.extend_from_slice(circuit);
        want.extend_from_slice(&0u32.to_be_bytes()); // mps_max_bond_dim
        want.extend_from_slice(&0u32.to_be_bytes()); // output_mode
        want.extend_from_slice(&0u64.to_be_bytes()); // shots
        want.extend_from_slice(&0u32.to_be_bytes()); // classical_bit_count
        want.extend_from_slice(&0u64.to_be_bytes()); // sample_seed
        want.extend_from_slice(&2u32.to_be_bytes());
        want.extend_from_slice(b"[]"); // observables
        want.extend_from_slice(&0u32.to_be_bytes()); // mps_site_order
        want.extend_from_slice(&0u32.to_be_bytes()); // security_level
        want.extend_from_slice(&0u32.to_be_bytes()); // mps_time_split
        want.push(0); // no tree
        want.extend_from_slice(&0u64.to_be_bytes()); // sv_leaf_rows
        want.push(0); // no segment
        want.extend_from_slice(&0u32.to_be_bytes()); // deadline_secs
        want.extend_from_slice(&[1, 2]); // noise, readout_error only
        want.extend_from_slice(&0.25f64.to_bits().to_be_bytes());
        assert_eq!(serialize_dispatch_payload_v2(&sub).unwrap(), want);
    }

    /// A proof job's `cproof` follows every other field, and only when present: a dispatch
    /// without it keeps its bytes. Core gets the parent task with the primes.
    #[test]
    fn dispatch_v2_appends_the_cproof_job() {
        let json = concat!(
            r#"{"task_id":"s","parent_task_id":"p","circuit_id":"c","qubit_count":1,"#,
            r#""original_qubit_count":1,"slice_id":"0","required_votes":1,"#,
            r#""cproof":{"m":300,"j_first":2,"j_count":7}}"#
        );
        let job: SubTask = serde_json::from_str(json).expect("job");
        assert_eq!(
            job.cproof,
            Some(CproofDispatch {
                m: 300,
                j_first: 2,
                j_count: 7
            })
        );
        let plain = SubTask {
            cproof: None,
            ..job.clone()
        };
        let mut want = serialize_dispatch_payload_v2(&plain).unwrap();
        want.extend_from_slice(&[1, 0x01, 0x2c, 0, 2, 0, 7]);
        assert_eq!(serialize_dispatch_payload_v2(&job).unwrap(), want);

        let request = job.into_compute_request("peer");
        assert_eq!(
            request.cproof,
            Some(crate::domain::models::CproofRequest {
                task_id: "p".into(),
                m: 300,
                j_first: 2,
                j_count: 7
            })
        );
        let body = serde_json::to_value(&request).unwrap();
        assert_eq!(body["cproof"]["task_id"], "p");
        // Its bid was for the parent's proof announcement.
        assert_eq!(request.bid_task_id().as_deref(), Some("p:cproof"));
        assert!(crate::domain::models::is_cproof_announcement("p:cproof"));
        assert!(!crate::domain::models::is_cproof_announcement("p"));
        let plain = plain.into_compute_request("peer");
        assert_eq!(plain.bid_task_id().as_deref(), Some("p"));
        let body = serde_json::to_value(plain).unwrap();
        assert!(body.get("cproof").is_none());
    }

    /// One signature fits one dispatch: fields that the v1 layout could not tell apart differ.
    #[test]
    fn dispatch_v2_reads_one_way() {
        let base = SubTask {
            task_id: "s".into(),
            parent_task_id: "p".into(),
            circuit_id: "c".into(),
            slice_id: "0".into(),
            required_votes: 1,
            ..Default::default()
        };
        let noise = |d: Option<f64>, r: Option<f64>| {
            Some(crate::domain::models::NoiseModel {
                depolarizing_p: d,
                readout_error: r,
            })
        };
        let pairs = [
            (
                SubTask {
                    mps_time_split: 120,
                    ..base.clone()
                },
                SubTask {
                    deadline_secs: 120,
                    ..base.clone()
                },
            ),
            (
                SubTask {
                    sv_leaf_rows: 7 << 32 | 9,
                    ..base.clone()
                },
                SubTask {
                    mps_time_split: 7,
                    deadline_secs: 9,
                    ..base.clone()
                },
            ),
            (
                SubTask {
                    noise_model: noise(Some(0.01), None),
                    ..base.clone()
                },
                base.clone(),
            ),
            (
                SubTask {
                    noise_model: noise(None, None),
                    ..base.clone()
                },
                base.clone(),
            ),
            (
                SubTask {
                    noise_model: noise(Some(0.0), None),
                    ..base.clone()
                },
                SubTask {
                    noise_model: noise(None, Some(0.0)),
                    ..base.clone()
                },
            ),
            (
                SubTask {
                    task_id: "sp".into(),
                    parent_task_id: String::new(),
                    ..base.clone()
                },
                base.clone(),
            ),
        ];
        for (i, (a, b)) in pairs.iter().enumerate() {
            assert_ne!(
                serialize_dispatch_payload_v2(a).unwrap(),
                serialize_dispatch_payload_v2(b).unwrap(),
                "pair {i}"
            );
        }
    }

    #[test]
    fn a_dispatch_needs_its_signature_v2() {
        use ed25519_dalek::{Signer, SigningKey};
        let key = SigningKey::from_bytes(&[7u8; 32]);
        let public = STANDARD.encode(key.verifying_key().to_bytes());
        let sub: SubTask = serde_json::from_str(DISPATCH_V2_FIXTURE).expect("fixture");
        let sig = STANDARD.encode(
            key.sign(&serialize_dispatch_payload_v2(&sub).unwrap())
                .to_bytes(),
        );
        let message = |sub_task: SubTask, signature_v2: Option<String>| TaskDispatchMessage {
            sub_task,
            signature_v2,
        };

        assert!(
            verify_dispatch_signature(&message(sub.clone(), Some(sig.clone())), &public).is_ok()
        );
        // Without signature_v2 a dispatch is refused, whatever its v1 signature says.
        let err = verify_dispatch_signature(&message(sub.clone(), None), &public).unwrap_err();
        assert!(err.contains("no signature_v2"), "{err}");
        // A changed or dropped noise model fails.
        let mut louder = sub.clone();
        louder.noise_model.as_mut().unwrap().depolarizing_p = Some(0.5);
        assert!(verify_dispatch_signature(&message(louder, Some(sig.clone())), &public).is_err());
        let mut quiet = sub.clone();
        quiet.noise_model = None;
        assert!(verify_dispatch_signature(&message(quiet, Some(sig.clone())), &public).is_err());
        // A time split read as a deadline fails.
        let mut moved = sub;
        moved.deadline_secs = moved.mps_time_split;
        moved.mps_time_split = 0;
        assert!(verify_dispatch_signature(&message(moved, Some(sig)), &public).is_err());
    }

    /// The orchestrator's dispatch JSON carries both signatures; only v2 is read.
    #[test]
    fn a_dispatch_message_reads_with_both_signatures() {
        let raw = format!(
            r#"{{"sub_task":{DISPATCH_V2_FIXTURE},"signature":"djE=","signature_v2":"djI="}}"#
        );
        let message: TaskDispatchMessage = serde_json::from_str(&raw).expect("message");
        assert_eq!(message.signature_v2.as_deref(), Some("djI="));
    }
}
