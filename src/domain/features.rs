//! Feature bitmasks derived from wqc-core `/gates` (mirrors orchestrator `bid.RequiredFeatures`).

pub const FEATURE_STANDARD_GATES: u32 = 1 << 0;
pub const FEATURE_CUSTOM_UNITARY: u32 = 1 << 1;
/// Network trees that take a CNOT or CZ as `control` and `target` halves.
/// wqc-core lists `NETWORK_GATE_SPLIT` under `/gates`.
pub const FEATURE_NETWORK_GATE_SPLIT: u32 = 1 << 3;
/// This node judges announced `work` against its own speed and timeout
/// (docs `work-budget.md` §3). Set when core reports its rates.
pub const FEATURE_WORK_BUDGET: u32 = 1 << 4;
/// This node proves v2 (sv-stark) leaves up to its bid's `sv_max_rows`. Set when that is
/// nonzero.
pub const FEATURE_SV_STARK_V2: u32 = 1 << 5;
/// This node also proves mid-circuit circuits (RESET, IF, a gate after a MEASURE) as v2
/// leaves, rewritten by `wqc_sv_stark::wire::parse_leaf`. Set with [`FEATURE_SV_STARK_V2`]
/// when core reports `sv_dynamic`.
pub const FEATURE_SV_STARK_DYNAMIC: u32 = 1 << 6;
/// This node also proves `statevector_scalar` and `expectation` sub-tasks as v2 unitary leaves
/// and publishes their final state (`proof.sv_state_b64`). Set with [`FEATURE_SV_STARK_V2`]
/// when core reports `sv_state_outputs`.
pub const FEATURE_SV_STATE_OUTPUTS: u32 = 1 << 7;
/// This node also proves the tail of a circuit too deep for one v2 leaf (`sv_segment`: the
/// whole circuit, the cut and the tail's index), from the state the gates before the cut
/// reach. Set with [`FEATURE_SV_STARK_V2`] when
/// core reports `sv_segments`.
pub const FEATURE_SV_SEGMENTS: u32 = 1 << 8;
/// This node also proves v2 leaves of 17 to 20 qubits (ancillas included), budgeting their
/// basis states (`wqc_sv_stark::leaf::sampling_effective_rows`) against its `sv_max_rows`. Set with
/// [`FEATURE_SV_STARK_V2`] when core reports `sv_max_qubits` of 20 or more.
pub const FEATURE_SV_WIDE_LEAVES: u32 = 1 << 9;
/// This node signs its capacity fields (`max_mps_qubits`, `sv_max_rows`, `max_bond_dim`) in
/// the bid's `signature_v2`. The orchestrator refuses a bid with this bit unless
/// `signature_v2` verifies.
pub const FEATURE_SIGNED_CAPACITY: u32 = 1 << 10;
/// This node reads `deadline_secs` in a dispatch and reports a sub-task as failed, rather
/// than compute it, once that deadline has passed in its queue (docs `p2p-protocols.md` §6).
pub const FEATURE_DISPATCH_DEADLINE: u32 = 1 << 11;
/// This node's wqc-core samples a noisy `sample_counts` circuit that measures only at the
/// end with its noise, one shot at a time (wqc-core lists `NOISY_TERMINAL_SAMPLES` in
/// `GET /gates`). An older core returns noiseless counts for such a circuit, so the
/// orchestrator sends it only to nodes with this bit (docs `p2p-protocols.md` §3).
pub const FEATURE_NOISY_TERMINAL_SAMPLES: u32 = 1 << 12;
/// This node verifies a dispatch's `signature_v2`, which covers every field it acts on
/// (`noise_model` among them) in a layout that reads only one way, and refuses a dispatch
/// without one (docs `p2p-protocols.md` §3.2). Set on every bid.
pub const FEATURE_SIGNED_DISPATCH: u32 = 1 << 13;
/// This node's wqc-core draws shots, mid-circuit outcomes, RESET and noise from the generator
/// of zk-STARK.md §7.1 (wqc-core lists `SAMPLING_RNG_CHACHA20` in `GET /gates`). An older core
/// returns other counts for the same seed, so the orchestrator sends a `sample_counts` task
/// only to nodes with this bit (docs `p2p-protocols.md` §4).
pub const FEATURE_SAMPLING_RNG: u32 = 1 << 14;
/// This node's wqc-core draws a mid-circuit MEASURE from the marginal of the state reached, not
/// of its 1e-4 grid, and carries that state in the trajectory witness (zk-STARK.md §7.1; wqc-core
/// lists `MEASURE_EXACT_MARGINAL` in `GET /gates`). An older core returns other counts for the
/// same seed, so the orchestrator sends a per-shot `sample_counts` task proved by v1 leaves only
/// to nodes with this bit (docs `p2p-protocols.md` §4).
pub const FEATURE_MEASURE_EXACT_MARGINAL: u32 = 1 << 15;
/// This node's wqc-core computes v1 results with the same bits on every platform (pure-Rust
/// libm and a GEMM that sums in a fixed order; wqc-core lists `V1_PORTABLE_MATH` in
/// `GET /gates`). An older core's last bit differs by platform, which can land a vote on another
/// grid point, so the orchestrator sends a task computed by v1 leaves only to nodes with this bit
/// (docs `p2p-protocols.md` §4).
pub const FEATURE_V1_PORTABLE_MATH: u32 = 1 << 16;
/// This node's wqc-core contracts one slice of a network tree's `sliced` edges, snaps it to the
/// slice grid and proves only the all-zero slice (wqc-core lists `NETWORK_EDGE_SLICE` in
/// `GET /gates`). An older core drops `sliced` and refuses the slice's `n_<edge>` assignments
/// (400), so the orchestrator sends a sliced tree only to nodes with this bit (docs
/// `p2p-protocols.md` §4).
pub const FEATURE_NETWORK_EDGE_SLICE: u32 = 1 << 17;
/// This node's wqc-core proves contraction proof jobs: a dispatch with `cproof` proves its
/// slice's exact contraction modulo the job's primes on the proof tree (wqc-core lists
/// `CONTRACTION_PROOF` in `GET /gates`; zk-STARK.md §6.8). An older core ignores the field and
/// contracts the slice, and an older node signs the dispatch without it and rejects it, so the
/// orchestrator announces proof jobs only to nodes with this bit (docs `p2p-protocols.md` §4).
pub const FEATURE_CONTRACTION_PROOF: u32 = 1 << 18;

/// What this node proves as v2 (sv-stark) leaves. The other two need `proves`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SvCapability {
    /// v2 leaves at all (bit 5).
    pub proves: bool,
    /// Mid-circuit circuits too (bit 6).
    pub dynamic: bool,
    /// `statevector_scalar` and `expectation` with a published state (bit 7).
    pub state_outputs: bool,
    /// Segments of a circuit too deep for one leaf (bit 8).
    pub segments: bool,
    /// Leaves of 17 to 20 qubits (bit 9).
    pub wide: bool,
}

/// Maps gate names (from `GET /gates`) to the orchestrator feature bitmask.
pub fn features_from_gates(gates: &[String]) -> u32 {
    let mut features = 0u32;
    for gate in gates {
        apply_gate_feature(&mut features, gate);
    }
    features
}

fn apply_gate_feature(features: &mut u32, gate: &str) {
    match gate {
        "H" | "X" | "Y" | "Z" | "S" | "T" | "CNOT" | "CZ" | "CCNOT" => {
            *features |= FEATURE_STANDARD_GATES;
        }
        "RX" | "RY" | "RZ" => {
            *features |= FEATURE_CUSTOM_UNITARY;
        }
        "NETWORK_GATE_SPLIT" => {
            *features |= FEATURE_NETWORK_GATE_SPLIT;
        }
        "NOISY_TERMINAL_SAMPLES" => {
            *features |= FEATURE_NOISY_TERMINAL_SAMPLES;
        }
        "SAMPLING_RNG_CHACHA20" => {
            *features |= FEATURE_SAMPLING_RNG;
        }
        "MEASURE_EXACT_MARGINAL" => {
            *features |= FEATURE_MEASURE_EXACT_MARGINAL;
        }
        "V1_PORTABLE_MATH" => {
            *features |= FEATURE_V1_PORTABLE_MATH;
        }
        "NETWORK_EDGE_SLICE" => {
            *features |= FEATURE_NETWORK_EDGE_SLICE;
        }
        "CONTRACTION_PROOF" => {
            *features |= FEATURE_CONTRACTION_PROOF;
        }
        _ => {}
    }
}

/// This node's bid mask: the gate features, plus [`FEATURE_WORK_BUDGET`] when
/// it can judge work, and the v2 bits of `sv`: [`FEATURE_SV_STARK_V2`] when it
/// proves v2 leaves, with [`FEATURE_SV_STARK_DYNAMIC`] and
/// [`FEATURE_SV_STATE_OUTPUTS`] for what else those cover.
pub fn node_features(gates: &[String], judges_work: bool, sv: SvCapability) -> u32 {
    let mut features = features_from_gates(gates);
    if judges_work {
        features |= FEATURE_WORK_BUDGET;
    }
    if sv.proves {
        features |= FEATURE_SV_STARK_V2;
        if sv.dynamic {
            features |= FEATURE_SV_STARK_DYNAMIC;
        }
        if sv.state_outputs {
            features |= FEATURE_SV_STATE_OUTPUTS;
        }
        if sv.segments {
            features |= FEATURE_SV_SEGMENTS;
        }
        if sv.wide {
            features |= FEATURE_SV_WIDE_LEAVES;
        }
    }
    features
}

/// Returns true when `supported` covers every bit in `required`.
pub fn supports_required_features(supported: u32, required: u32) -> bool {
    (supported & required) == required
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_gates_only() {
        let gates = vec!["H".into(), "CNOT".into()];
        assert_eq!(features_from_gates(&gates), FEATURE_STANDARD_GATES);
    }

    #[test]
    fn rotation_adds_custom_unitary_bit() {
        let gates = vec!["H".into(), "RX".into()];
        assert_eq!(
            features_from_gates(&gates),
            FEATURE_STANDARD_GATES | FEATURE_CUSTOM_UNITARY
        );
    }

    #[test]
    fn work_budget_bit_follows_core_rates() {
        let gates = vec!["H".into()];
        assert_eq!(
            node_features(&gates, false, SvCapability::default()),
            FEATURE_STANDARD_GATES
        );
        assert_eq!(
            node_features(&gates, true, SvCapability::default()),
            FEATURE_STANDARD_GATES | FEATURE_WORK_BUDGET
        );
    }

    #[test]
    fn sv_stark_bit_follows_sv_max_rows() {
        let gates = vec!["H".into()];
        assert_eq!(
            node_features(
                &gates,
                false,
                SvCapability {
                    proves: true,
                    dynamic: false,
                    state_outputs: false,
                    segments: false,
                    wide: false
                }
            ),
            FEATURE_STANDARD_GATES | FEATURE_SV_STARK_V2
        );
        assert_eq!(FEATURE_SV_STARK_V2, 1 << 5);
    }

    #[test]
    fn sv_dynamic_bit_needs_the_v2_bit() {
        let gates = vec!["H".into()];
        assert_eq!(
            node_features(
                &gates,
                false,
                SvCapability {
                    proves: true,
                    dynamic: true,
                    state_outputs: false,
                    segments: false,
                    wide: false
                }
            ),
            FEATURE_STANDARD_GATES | FEATURE_SV_STARK_V2 | FEATURE_SV_STARK_DYNAMIC
        );
        assert_eq!(
            node_features(
                &gates,
                false,
                SvCapability {
                    proves: false,
                    dynamic: true,
                    state_outputs: true,
                    segments: false,
                    wide: false
                }
            ),
            FEATURE_STANDARD_GATES
        );
        assert_eq!(FEATURE_SV_STARK_DYNAMIC, 1 << 6);
    }

    #[test]
    fn sv_state_outputs_bit_needs_the_v2_bit() {
        let gates = vec!["H".into()];
        assert_eq!(
            node_features(
                &gates,
                false,
                SvCapability {
                    proves: true,
                    dynamic: false,
                    state_outputs: true,
                    segments: false,
                    wide: false
                }
            ),
            FEATURE_STANDARD_GATES | FEATURE_SV_STARK_V2 | FEATURE_SV_STATE_OUTPUTS
        );
        assert_eq!(FEATURE_SV_STATE_OUTPUTS, 1 << 7);
    }

    #[test]
    fn sv_segments_bit_needs_the_v2_bit() {
        let gates = vec!["H".into()];
        let sv = |proves| SvCapability {
            proves,
            dynamic: false,
            state_outputs: false,
            segments: true,
            wide: false,
        };
        assert_eq!(
            node_features(&gates, false, sv(true)),
            FEATURE_STANDARD_GATES | FEATURE_SV_STARK_V2 | FEATURE_SV_SEGMENTS
        );
        assert_eq!(
            node_features(&gates, false, sv(false)),
            FEATURE_STANDARD_GATES
        );
        assert_eq!(FEATURE_SV_SEGMENTS, 1 << 8);
    }

    #[test]
    fn empty_gate_list_yields_zero() {
        assert_eq!(features_from_gates(&[]), 0);
    }

    #[test]
    fn core_split_capability_sets_its_bit() {
        let gates = vec!["CNOT".into(), "NETWORK_GATE_SPLIT".into()];
        let features = features_from_gates(&gates);
        assert_eq!(
            features,
            FEATURE_STANDARD_GATES | FEATURE_NETWORK_GATE_SPLIT
        );
        assert!(!supports_required_features(
            FEATURE_STANDARD_GATES,
            FEATURE_STANDARD_GATES | FEATURE_NETWORK_GATE_SPLIT
        ));
        assert!(supports_required_features(
            features,
            FEATURE_STANDARD_GATES | FEATURE_NETWORK_GATE_SPLIT
        ));
    }

    // A core that samples noise at the end says so in its gate list; a node
    // with an older core does not bid on such a task.
    #[test]
    fn core_noisy_terminal_capability_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "NETWORK_GATE_SPLIT".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "NOISY_TERMINAL_SAMPLES".into(),
            "NETWORK_GATE_SPLIT".into(),
        ]);
        assert_eq!(newer, older | FEATURE_NOISY_TERMINAL_SAMPLES);
        let required = FEATURE_STANDARD_GATES | FEATURE_NOISY_TERMINAL_SAMPLES;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // A core that draws by the generator of zk-STARK.md §7.1 says so in its
    // gate list; a node with an older core, whose counts for the same seed
    // differ, does not bid on a sample_counts task.
    #[test]
    fn core_sampling_generator_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "NOISY_TERMINAL_SAMPLES".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "NOISY_TERMINAL_SAMPLES".into(),
            "SAMPLING_RNG_CHACHA20".into(),
        ]);
        assert_eq!(newer, older | FEATURE_SAMPLING_RNG);
        let required = FEATURE_STANDARD_GATES | FEATURE_SAMPLING_RNG;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // A core that draws a MEASURE from the exact marginal says so in its gate
    // list; a node with an older core, whose counts for the same seed differ
    // and whose proofs an older verifier refuses, does not bid on such a task.
    #[test]
    fn core_exact_marginal_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "SAMPLING_RNG_CHACHA20".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "SAMPLING_RNG_CHACHA20".into(),
            "MEASURE_EXACT_MARGINAL".into(),
        ]);
        assert_eq!(newer, older | FEATURE_MEASURE_EXACT_MARGINAL);
        let required = FEATURE_STANDARD_GATES | FEATURE_MEASURE_EXACT_MARGINAL;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // A core whose v1 results have the same bits on every platform says so in
    // its gate list; a node with an older core, whose last bit can differ from
    // the quorum's, does not bid on a task computed by v1 leaves.
    #[test]
    fn core_portable_math_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "MEASURE_EXACT_MARGINAL".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "MEASURE_EXACT_MARGINAL".into(),
            "V1_PORTABLE_MATH".into(),
        ]);
        assert_eq!(newer, older | FEATURE_V1_PORTABLE_MATH);
        let required = FEATURE_STANDARD_GATES | FEATURE_V1_PORTABLE_MATH;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // A core that contracts one slice of a sliced network tree says so in its
    // gate list; a node with an older core, which would contract the whole
    // network instead, does not bid on a sliced tree.
    #[test]
    fn core_edge_slice_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "NETWORK_GATE_SPLIT".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "NETWORK_EDGE_SLICE".into(),
            "NETWORK_GATE_SPLIT".into(),
        ]);
        assert_eq!(newer, older | FEATURE_NETWORK_EDGE_SLICE);
        let required = FEATURE_STANDARD_GATES | FEATURE_NETWORK_EDGE_SLICE;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // A core that proves contraction proof jobs says so in its gate list; a node with an
    // older core, which would contract the slice instead, does not bid on proof jobs.
    #[test]
    fn core_contraction_proof_sets_its_bit() {
        let older = features_from_gates(&["CNOT".into(), "NETWORK_EDGE_SLICE".into()]);
        let newer = features_from_gates(&[
            "CNOT".into(),
            "CONTRACTION_PROOF".into(),
            "NETWORK_EDGE_SLICE".into(),
        ]);
        assert_eq!(newer, older | FEATURE_CONTRACTION_PROOF);
        let required = FEATURE_STANDARD_GATES | FEATURE_CONTRACTION_PROOF;
        assert!(!supports_required_features(older, required));
        assert!(supports_required_features(newer, required));
    }

    // The bit numbers are wire: the orchestrator asks for the same ones
    // (p2p-protocols.md §4), and nothing else would notice one side moving.
    #[test]
    fn feature_bits_keep_their_numbers() {
        for (name, got, bit) in [
            ("standard gates", FEATURE_STANDARD_GATES, 0),
            ("custom unitary", FEATURE_CUSTOM_UNITARY, 1),
            ("network gate split", FEATURE_NETWORK_GATE_SPLIT, 3),
            ("work budget", FEATURE_WORK_BUDGET, 4),
            ("sv-stark v2", FEATURE_SV_STARK_V2, 5),
            ("sv-stark dynamic", FEATURE_SV_STARK_DYNAMIC, 6),
            ("sv state outputs", FEATURE_SV_STATE_OUTPUTS, 7),
            ("sv segments", FEATURE_SV_SEGMENTS, 8),
            ("sv wide leaves", FEATURE_SV_WIDE_LEAVES, 9),
            ("signed capacity", FEATURE_SIGNED_CAPACITY, 10),
            ("dispatch deadline", FEATURE_DISPATCH_DEADLINE, 11),
            ("noisy terminal samples", FEATURE_NOISY_TERMINAL_SAMPLES, 12),
            ("signed dispatch", FEATURE_SIGNED_DISPATCH, 13),
            ("sampling rng", FEATURE_SAMPLING_RNG, 14),
            ("measure exact marginal", FEATURE_MEASURE_EXACT_MARGINAL, 15),
            ("v1 portable math", FEATURE_V1_PORTABLE_MATH, 16),
            ("network edge slice", FEATURE_NETWORK_EDGE_SLICE, 17),
            ("contraction proof", FEATURE_CONTRACTION_PROOF, 18),
        ] {
            assert_eq!(got, 1u32 << bit, "{name}");
        }
    }
}

#[cfg(test)]
mod wide_tests {
    use super::*;

    #[test]
    fn sv_wide_bit_needs_the_v2_bit() {
        let gates = vec!["H".into()];
        let sv = |proves| SvCapability {
            proves,
            wide: true,
            ..SvCapability::default()
        };
        assert_eq!(
            node_features(&gates, false, sv(true)),
            FEATURE_STANDARD_GATES | FEATURE_SV_STARK_V2 | FEATURE_SV_WIDE_LEAVES
        );
        assert_eq!(
            node_features(&gates, false, sv(false)),
            FEATURE_STANDARD_GATES
        );
        assert_eq!(FEATURE_SV_WIDE_LEAVES, 1 << 9);
    }
}
