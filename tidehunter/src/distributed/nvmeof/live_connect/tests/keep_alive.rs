use super::*;

/// The keep-alive never outlasts the resume budget it was chosen for.
#[test]
fn keep_alive_fits_the_configured_resume_budget() {
    assert_eq!(super::keep_alive_tmo(50), 1);
    assert_eq!(super::keep_alive_tmo(1_000), 2);
    assert_eq!(super::keep_alive_tmo(2_000), 4);
    assert_eq!(super::keep_alive_tmo(2_500), 5);
    assert_eq!(super::keep_alive_tmo(30_000), 5);
    let target: LiveConnectTarget = serde_json::from_value(serde_json::json!({
        "nqn": "nqn.2026-01.test:wal", "uuid": vec![1; 16], "nsid": 1,
        "bytes": 4096, "block_size": 4096, "address": "127.0.0.1",
        "service": 4420, "transport": "tcp"
    }))
    .unwrap();
    let options = connect_options(
        &target,
        "nqn.2026-01.test:host",
        [2; 16],
        super::keep_alive_tmo(1_000),
    );
    assert!(
        options.contains("keep_alive_tmo=2"),
        "the derived keep-alive reaches the connect options: {options}"
    );
}

/// The delete keep-alive covers namespace removal with margin and stays in
/// the NVMe KATO range. nvmet can expire as early as 0.5 x kato, so the
/// formula uses 2 x 1.5 x namespaces x 60 ms.
#[test]
fn delete_keep_alive_covers_namespace_removal_and_caps() {
    assert_eq!(
        super::delete_keep_alive_tmo(0),
        60,
        "an empty controller still gets the 60 s minimum"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(221),
        60,
        "W2's 221 namespaces need 40 s, clamped to the 60 s minimum"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(400),
        72,
        "400 namespaces need 72 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(600),
        108,
        "600 namespaces need 108 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(601),
        109,
        "601 namespaces need 109 s after rounding up"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(1_024),
        185,
        "the 1024-namespace cap needs 185 s at 180 ms per namespace"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(2_550),
        255,
        "the delete keep-alive is capped at 255 s"
    );
    assert_eq!(
        super::delete_keep_alive_tmo(u32::MAX),
        255,
        "a huge namespace count saturates at the 255 s cap"
    );
}

/// Empty controllers skip the raise; a failed namespace count uses the
/// maximum KATO.
#[test]
fn delete_keep_alive_skips_empty_and_uses_max_on_count_error() {
    assert_eq!(
        super::delete_keep_alive_for(Some(0), false),
        None,
        "an empty controller must not raise the target keep-alive"
    );
    assert_eq!(
        super::delete_keep_alive_for(None, false),
        Some(255),
        "a failed namespace count must use the maximum KATO"
    );
    assert_eq!(
        super::delete_keep_alive_for(Some(400), false),
        Some(72),
        "400 namespaces use the computed 72 s KATO"
    );
}

/// A live controller eviction raises KATO and extends the delete deadline;
/// a lost controller does neither.
#[test]
fn live_eviction_raises_and_extends_but_lost_does_neither() {
    let now = Instant::now();
    let deadline = now + Duration::from_secs(30);
    assert_eq!(
        super::delete_keep_alive_for(Some(400), false),
        Some(72),
        "a live eviction raises the computed KATO"
    );
    assert!(
        super::delete_deadline_for(deadline, now, Some(400), false) > deadline,
        "a live eviction extends the delete deadline"
    );
    assert_eq!(
        super::delete_keep_alive_for(Some(400), true),
        None,
        "a lost controller skips the raise"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, Some(400), true),
        deadline,
        "a lost controller keeps the caller deadline"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, Some(0), false),
        deadline,
        "an empty controller keeps the caller deadline"
    );
    assert_eq!(
        super::delete_deadline_for(deadline, now, None, false),
        now + Duration::from_secs(255),
        "a failed namespace count uses the maximum deadline"
    );
}

/// The admin passthrough command must match `struct nvme_passthru_cmd` from
/// the kernel UAPI, because the ioctl reads it as that C layout.
#[test]
fn nvme_admin_command_matches_kernel_passthru_layout() {
    use std::mem::{offset_of, size_of};
    assert_eq!(
        size_of::<super::NvmeAdminCommand>(),
        72,
        "nvme_passthru_cmd is 72 bytes on Linux"
    );
    assert_eq!(offset_of!(super::NvmeAdminCommand, opcode), 0);
    assert_eq!(offset_of!(super::NvmeAdminCommand, nsid), 4);
    assert_eq!(offset_of!(super::NvmeAdminCommand, addr), 24);
    assert_eq!(offset_of!(super::NvmeAdminCommand, cdw10), 40);
    assert_eq!(offset_of!(super::NvmeAdminCommand, cdw11), 44);
    assert_eq!(offset_of!(super::NvmeAdminCommand, timeout_ms), 64);
    assert_eq!(offset_of!(super::NvmeAdminCommand, result), 68);
}
