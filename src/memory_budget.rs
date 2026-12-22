//! Dense statevector memory envelope: `2^n × 16` bytes (matches wqc-core / orchestrator Gas).

pub const DENSE_AMPLITUDE_BYTES: u64 = 16;
/// Bond at which `max_mps_qubits` is measured: wqc-core's default χ for a task
/// that names none, and the χ the orchestrator scales from (`N·χ²/128²`).
pub const MPS_BOND_DIM: u64 = 128;
/// Bytes per site at bond χ: `χ × 2 × χ × 16` (complex64) = `χ² × 32`.
pub const MPS_SITE_FACTOR_BYTES: u64 = 32;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
const GIB_U64: u64 = 1024 * 1024 * 1024;

pub const HOST_MEMORY_RESERVE_THRESHOLD_GIB: u64 = 16;
pub const HOST_MEMORY_RESERVE_SMALL_GIB: u64 = 1;
pub const HOST_MEMORY_RESERVE_LARGE_GIB: u64 = 2;

/// Headroom subtracted from adapter VRAM budget before intersecting with RAM.
pub const VRAM_MEMORY_RESERVE_GIB: u64 = 1;

/// Share of the memory budget one workload may take: a v2 leaf (`sv_max_rows`) or a
/// χ=128 MPS (`max_mps_qubits`). The rest covers the process and working buffers.
pub const MEMORY_SHARE: f64 = 0.8;

/// Which envelope limited the effective dense budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryCapSource {
    Ram,
    Vram,
}

impl MemoryCapSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ram => "ram",
            Self::Vram => "vram",
        }
    }
}

/// Free memory a bid leaves to the rest of the host on top of what it takes
/// (docs `p2p-protocols.md` §5): other programs may grow while the node waits for the
/// dispatch. The configured budget already leaves the host its reserve (1 or 2 GiB), so
/// this margin is smaller.
pub const LIVE_MEMORY_MARGIN_BYTES: u64 = GIB_U64 / 2;

/// What a bid reads of the host's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeMemory {
    /// The host's free memory ([`host_available_memory_bytes`]).
    pub available_bytes: u64,
    /// The core's own resident memory (`process_memory_bytes` in `/sysinfo`): a sub-task
    /// runs in that process, so it counts as free to it.
    pub core_bytes: u64,
}

/// The budget a bid or a start may use: the configured budget, but no more than the host's
/// free memory plus the core's own, less [`LIVE_MEMORY_MARGIN_BYTES`]. Without a reading
/// (`None`: a core that does not report its memory, or a host that reports no free memory)
/// the configured budget stands.
pub fn live_ram_budget(configured_bytes: u64, free: Option<FreeMemory>) -> u64 {
    match free {
        Some(f) if f.available_bytes > 0 => configured_bytes.min(
            f.available_bytes
                .saturating_add(f.core_bytes)
                .saturating_sub(LIVE_MEMORY_MARGIN_BYTES),
        ),
        _ => configured_bytes,
    }
}

/// The host's free memory now (bytes), what it can give without pushing other programs
/// out: on Linux `MemAvailable`; on macOS [`macos_available_bytes`]. 0 when unknown.
pub fn host_available_memory_bytes() -> u64 {
    let mut sys = sysinfo::System::new();
    sys.refresh_memory();
    #[cfg(target_os = "macos")]
    if let Some(pages) = macos::vm_pages() {
        return macos_available_bytes(sys.total_memory(), pages);
    }
    sys.available_memory()
}

/// Page counts of the macOS VM statistics (`host_statistics64`, as `vm_stat` prints them).
#[derive(Debug, Clone, Copy)]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub struct VmPages {
    pub page_bytes: u64,
    /// Anonymous pages (`internal_page_count`).
    pub internal: u64,
    pub purgeable: u64,
    pub wired: u64,
    /// Pages the compressor occupies (`compressor_page_count`).
    pub compressor: u64,
}

/// What macOS can give without compressing or swapping other programs: total memory less
/// what Activity Monitor counts as used, app memory (anonymous less purgeable pages), wired
/// memory and the compressor's pages. File cache and free pages count as available.
/// sysinfo 0.30 takes free + inactive + purgeable less the compressor's pages instead, which
/// is 0 on a host whose compressor holds more than its inactive pages.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn macos_available_bytes(total_bytes: u64, p: VmPages) -> u64 {
    let used = p
        .internal
        .saturating_sub(p.purgeable)
        .saturating_add(p.wired)
        .saturating_add(p.compressor)
        .saturating_mul(p.page_bytes);
    total_bytes.saturating_sub(used)
}

#[cfg(target_os = "macos")]
mod macos {
    use super::VmPages;

    /// The host port, taken once: each `mach_host_self` adds a send right.
    fn host_port() -> libc::mach_port_t {
        static PORT: std::sync::OnceLock<libc::mach_port_t> = std::sync::OnceLock::new();
        // SAFETY: `mach_host_self` takes no arguments and returns the host's name port.
        #[allow(deprecated)]
        *PORT.get_or_init(|| unsafe { libc::mach_host_self() })
    }

    pub fn vm_pages() -> Option<VmPages> {
        // SAFETY: `host_statistics64` writes at most `count` integers into `stat`, which is
        // `HOST_VM_INFO64_COUNT` integers long; `vm_page_size` is set once at startup.
        unsafe {
            let mut stat: libc::vm_statistics64 = std::mem::zeroed();
            let mut count = libc::HOST_VM_INFO64_COUNT;
            let rc = libc::host_statistics64(
                host_port(),
                libc::HOST_VM_INFO64,
                &mut stat as *mut libc::vm_statistics64 as *mut libc::integer_t,
                &mut count,
            );
            if rc != libc::KERN_SUCCESS {
                return None;
            }
            Some(VmPages {
                page_bytes: libc::vm_page_size as u64,
                internal: u64::from(stat.internal_page_count),
                purgeable: u64::from(stat.purgeable_count),
                wired: u64::from(stat.wire_count),
                compressor: u64::from(stat.compressor_page_count),
            })
        }
    }
}

/// Headroom to leave on the host (GiB).
pub fn host_memory_reserve_gib(total_gib: u64) -> u64 {
    if total_gib >= HOST_MEMORY_RESERVE_THRESHOLD_GIB {
        HOST_MEMORY_RESERVE_LARGE_GIB
    } else {
        HOST_MEMORY_RESERVE_SMALL_GIB
    }
}

/// Maximum WQC memory budget (bytes) from total physical RAM (bytes).
/// Subtracts the reserve from the exact total, so the fraction of a GiB is kept
/// (a 3.8 GiB host gets 2.8 GiB, not 2 GiB). Matches wqc-core (same test vectors there).
pub fn max_wqc_memory_bytes_from_total(total_bytes: u64) -> u64 {
    let reserve = host_memory_reserve_gib(total_bytes / GIB_U64).saturating_mul(GIB_U64);
    total_bytes.saturating_sub(reserve).max(GIB_U64)
}

/// Compact width whose χ=128 MPS workspace (`N · χ² · 32`) fits in [`MEMORY_SHARE`] of
/// `budget_bytes`. The bid field is `u32`, so a wider budget advertises `u32::MAX` and no more.
pub fn max_qubits_from_mps_memory_budget(budget_bytes: u64) -> usize {
    let per_qubit = MPS_BOND_DIM
        .saturating_mul(MPS_BOND_DIM)
        .saturating_mul(MPS_SITE_FACTOR_BYTES);
    let usable = (budget_bytes as f64 * MEMORY_SHARE) as u64;
    if per_qubit == 0 || usable < per_qubit {
        return 0;
    }
    let width = (usable / per_qubit).min(u64::from(u32::MAX));
    usize::try_from(width).unwrap_or(usize::MAX)
}

/// Maximum compact qubit width storable in `budget_bytes` at dense amplitude resolution.
pub fn max_qubits_from_dense_memory_budget(budget_bytes: u64) -> usize {
    if budget_bytes < DENSE_AMPLITUDE_BYTES {
        return 0;
    }
    let mut n = 0usize;
    while n < 63 && DENSE_AMPLITUDE_BYTES.saturating_mul(1u64 << n) <= budget_bytes {
        n += 1;
    }
    n.saturating_sub(1)
}

/// Caps operator-requested WQC memory budget to host total minus reserve.
/// `None` request = use full host−reserve (unset `WQC_MAX_MEMORY_GB`).
pub fn effective_memory_bytes(requested_gib: Option<f64>, total_physical_bytes: u64) -> u64 {
    let cap = max_wqc_memory_bytes_from_total(total_physical_bytes);
    match requested_gib {
        None => cap,
        Some(g) => ((g.max(0.0) * GIB) as u64).min(cap),
    }
}

/// Resolves `(dense_qubits, mps_qubits, effective_gib)` from optional `WQC_MAX_MEMORY_GB` and host RAM.
pub fn resolve_max_qubits_from_memory_gb(
    requested_gib: Option<f64>,
    total_physical_bytes: u64,
) -> (usize, usize, f64) {
    let bytes = effective_memory_bytes(requested_gib, total_physical_bytes);
    let effective_gib = bytes as f64 / GIB;
    (
        max_qubits_from_dense_memory_budget(bytes),
        max_qubits_from_mps_memory_budget(bytes),
        effective_gib,
    )
}

/// Intersect RAM budget with adapter VRAM budget (WebGPU).
/// Returns `(dense_qubits, mps_qubits, effective_gib, which cap won)`.
pub fn resolve_max_qubits_with_optional_vram(
    ram_budget_bytes: u64,
    vram_budget_bytes: Option<u64>,
) -> (usize, usize, f64, MemoryCapSource) {
    let (bytes, source) = match vram_budget_bytes.filter(|&b| b > 0) {
        Some(vram) => {
            let vram_usable = vram
                .saturating_sub(VRAM_MEMORY_RESERVE_GIB.saturating_mul(GIB_U64))
                .max(DENSE_AMPLITUDE_BYTES);
            if vram_usable < ram_budget_bytes {
                (vram_usable, MemoryCapSource::Vram)
            } else {
                (ram_budget_bytes, MemoryCapSource::Ram)
            }
        }
        None => (ram_budget_bytes, MemoryCapSource::Ram),
    };
    let effective_gib = bytes as f64 / GIB;
    (
        max_qubits_from_dense_memory_budget(bytes),
        max_qubits_from_mps_memory_budget(bytes),
        effective_gib,
        source,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // A 32 GiB Mac whose compressor holds 14 GiB (2026-12-22, `vm_stat`): sysinfo's
    // free + inactive + purgeable − compressor is 0; Activity Monitor leaves 6.9 GiB.
    #[test]
    fn macos_free_memory_counts_the_file_cache() {
        let pages = VmPages {
            page_bytes: 16384,
            internal: 528_202,
            purgeable: 90,
            wired: 180_739,
            compressor: 935_855,
        };
        assert_eq!(macos_available_bytes(32 * GIB_U64, pages), 7_412_875_264);
        // More used than the total (counts read apart): nothing, not an underflow.
        assert_eq!(macos_available_bytes(GIB_U64, pages), 0);
    }

    #[test]
    fn free_memory_caps_the_configured_budget() {
        let g = GIB_U64;
        let free = |available_bytes, core_bytes| {
            Some(FreeMemory {
                available_bytes,
                core_bytes,
            })
        };
        // 10 GiB free and the core's 0.5 GiB leave 10 GiB to a 16 GiB budget.
        assert_eq!(live_ram_budget(16 * g, free(10 * g, g / 2)), 10 * g);
        // More free than the budget: the budget stands.
        assert_eq!(live_ram_budget(16 * g, free(30 * g, 0)), 16 * g);
        // A 4 GB GKE node (2026-12-22): 2.62 GiB free and the core's 0.3 GiB cover
        // the configured 2.25 GiB.
        let mib = 1 << 20;
        assert_eq!(
            live_ram_budget(2304 * mib, free(2683 * mib, 300 * mib)),
            2304 * mib
        );
        // Less free than the margin: nothing.
        assert_eq!(live_ram_budget(16 * g, free(g / 4, 0)), 0);
        // No reading: the budget stands.
        assert_eq!(live_ram_budget(16 * g, free(0, g)), 16 * g);
        assert_eq!(live_ram_budget(16 * g, None), 16 * g);
    }

    #[test]
    fn mps_width_saturates_at_bid_field() {
        assert_eq!(
            max_qubits_from_mps_memory_budget(u64::MAX),
            u32::MAX as usize
        );
    }

    #[test]
    fn one_gib_yields_26_qubits() {
        let gib = GIB_U64;
        assert_eq!(max_qubits_from_dense_memory_budget(gib), 26);
        // 80% of 1 GiB over 512 KiB per site.
        assert_eq!(max_qubits_from_mps_memory_budget(gib), 1638);
    }

    #[test]
    fn sixteen_gib_yields_30_qubits() {
        let gib = 16 * GIB_U64;
        assert_eq!(max_qubits_from_dense_memory_budget(gib), 30);
    }

    #[test]
    fn caps_at_total_minus_one_gib_below_sixteen() {
        let total = 10 * GIB_U64;
        let bytes = effective_memory_bytes(Some(9.0), total);
        assert_eq!(bytes, 9 * GIB_U64);
    }

    #[test]
    fn caps_at_total_minus_two_gib_at_sixteen() {
        let total = 16 * GIB_U64;
        let bytes = effective_memory_bytes(Some(16.0), total);
        assert_eq!(bytes, 14 * GIB_U64);
    }

    #[test]
    fn unset_request_uses_host_minus_reserve() {
        let total = 32 * GIB_U64;
        let bytes = effective_memory_bytes(None, total);
        assert_eq!(bytes, 30 * GIB_U64);
        let total_small = 8 * GIB_U64;
        assert_eq!(effective_memory_bytes(None, total_small), 7 * GIB_U64);
    }

    #[test]
    fn resolve_applies_cap_before_qubit_conversion() {
        let total = 2 * GIB_U64;
        let (qubits, mps_qubits, effective_gib) =
            resolve_max_qubits_from_memory_gb(Some(16.0), total);
        assert!((effective_gib - 1.0).abs() < 0.01);
        assert_eq!(qubits, 26);
        assert_eq!(mps_qubits, max_qubits_from_mps_memory_budget(GIB_U64));
    }

    #[test]
    fn explicit_request_above_whole_gib_is_kept() {
        let mib = 1024 * 1024;
        // e2-medium reports about 3.83 GiB: cap 2.83 GiB, so 2.25 GiB is not cut to 2.
        let total = 3 * GIB_U64 + 850 * mib;
        assert_eq!(
            max_wqc_memory_bytes_from_total(total),
            2 * GIB_U64 + 850 * mib
        );
        assert_eq!(
            effective_memory_bytes(Some(2.25), total),
            2 * GIB_U64 + GIB_U64 / 4
        );
    }

    #[test]
    fn mps_width_leaves_a_fifth_of_the_budget() {
        // e2-medium on testnet: 2.25 GiB → 3686 sites (1.8 GiB of site tensors).
        let budget = 2 * GIB_U64 + GIB_U64 / 4;
        let width = max_qubits_from_mps_memory_budget(budget);
        assert_eq!(width, 3686);
        let per_site = MPS_BOND_DIM * MPS_BOND_DIM * MPS_SITE_FACTOR_BYTES;
        assert!(width as u64 * per_site <= (budget as f64 * MEMORY_SHARE) as u64);
        assert_eq!(max_qubits_from_mps_memory_budget(per_site), 0);
    }

    #[test]
    fn bytes_budget_is_at_least_one_gib() {
        assert_eq!(max_wqc_memory_bytes_from_total(0), GIB_U64);
        assert_eq!(
            max_wqc_memory_bytes_from_total(GIB_U64 + GIB_U64 / 2),
            GIB_U64
        );
    }

    #[test]
    fn max_memory_examples() {
        for (total, budget) in [(2, 1), (4, 3), (8, 7), (16, 14), (32, 30), (64, 62)] {
            assert_eq!(
                max_wqc_memory_bytes_from_total(total * GIB_U64),
                budget * GIB_U64
            );
        }
        let mib = 1024 * 1024;
        assert_eq!(
            max_wqc_memory_bytes_from_total(16 * GIB_U64 + 512 * mib),
            14 * GIB_U64 + 512 * mib
        );
    }

    #[test]
    fn vram_smaller_than_ram_wins() {
        let ram = 16 * GIB_U64;
        let vram = 4 * GIB_U64; // usable 3 GiB after 1 GiB reserve
        let (qubits, mps_qubits, gib, src) = resolve_max_qubits_with_optional_vram(ram, Some(vram));
        assert_eq!(src, MemoryCapSource::Vram);
        assert!((gib - 3.0).abs() < 0.01);
        assert_eq!(qubits, max_qubits_from_dense_memory_budget(3 * GIB_U64));
        assert_eq!(mps_qubits, max_qubits_from_mps_memory_budget(3 * GIB_U64));
    }

    #[test]
    fn ram_smaller_than_vram_wins() {
        let ram = 2 * GIB_U64;
        let vram = 24 * GIB_U64;
        let (_, _, gib, src) = resolve_max_qubits_with_optional_vram(ram, Some(vram));
        assert_eq!(src, MemoryCapSource::Ram);
        assert!((gib - 2.0).abs() < 0.01);
    }

    #[test]
    fn no_vram_keeps_ram() {
        let ram = 8 * GIB_U64;
        let (_, _, _, src) = resolve_max_qubits_with_optional_vram(ram, None);
        assert_eq!(src, MemoryCapSource::Ram);
    }
}
