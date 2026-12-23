//! Frozen owner-protocol wire tags. Bincode encodes an enum variant as its
//! declaration index, so the ordered variant list below *is* the tag table of
//! protocol 47. Changing it requires a protocol bump.

use super::{HARD_FRAME_LIMIT, PROTOCOL, Request, Response, TcpError, WireError, wire_codec};
use bincode::Options;
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};

/// Deserializer that records the variant list serde derives for an enum (in
/// declaration order, i.e. wire-tag order) and then stops.
struct VariantNames(Option<&'static [&'static str]>);

#[derive(Debug)]
struct Captured;
impl std::fmt::Display for Captured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("variant list captured")
    }
}
impl std::error::Error for Captured {}
impl de::Error for Captured {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self
    }
}

impl<'de> Deserializer<'de> for &mut VariantNames {
    type Error = Captured;
    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Captured> {
        Err(Captured)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, Captured> {
        self.0 = Some(variants);
        Err(Captured)
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct identifier ignored_any
    }
}

fn variants<T: for<'de> Deserialize<'de>>() -> &'static [&'static str] {
    let mut names = VariantNames(None);
    assert!(T::deserialize(&mut names).is_err());
    names.0.expect("an enum")
}

#[test]
fn protocol_44_request_tags_are_frozen() {
    assert_eq!(PROTOCOL, 47);
    assert_eq!(
        variants::<Request>(),
        [
            "RetirementFiles",                 // 0
            "Status",                          // 1
            "Fence",                           // 2
            "Seal",                            // 3
            "Stats",                           // 4
            "StatsDetailed",                   // 5
            "ConnectionProfile",               // 6
            "OwnerTimelineArm",                // 7
            "OwnerTimelineFetch",              // 8
            "RetiredCheckpointPosition",       // 9
            "RetireWalFiles",                  // 10
            "DurableProgress",                 // 11
            "PartitionStats",                  // 12
            "ReleaseLiveEpochPin",             // 13
            "ResolveLiveRecords",              // 14
            "LiveTargetStats",                 // 15
            "ShutdownLiveTarget",              // 16
            "LeaseLiveExtent",                 // 17
            "AdoptLiveExtent",                 // 18
            "OpenLiveExports",                 // 19
            "PreleaseLiveExtent",              // 20
            "ReplayLiveWal",                   // 21
            "ReadEvidence",                    // 22
            "ProcessResources",                // 23
            "InventoryPage",                   // 24
            "CheckTrimGeneration",             // 25
            "TrimGeneration",                  // 26
            "FileInventoryPage",               // 27
            "RelocationPage",                  // 28
            "ProvisionDatabase",               // 29
            "DropDatabase",                    // 30
            "RenewCoordinatorLease",           // 31
            "SessionProbe",                    // 32
            "OpenLiveArchive",                 // 33
            "LiveArchiveMapPage",              // 34
            "RetireArchiveFiles",              // 35
            "LiveArchiveRetirementStatus",     // 36
            "AckArchiveRetirement",            // 37
            "DeleteArchiveShard",              // 38
            "WaitLiveArchiveRetirementStatus", // 39
        ]
    );
}

#[test]
fn protocol_44_response_tags_are_frozen() {
    assert_eq!(
        variants::<Response>(),
        [
            "RetiredCheckpointPosition",   // 0
            "RetirementFiles",             // 1
            "Retired",                     // 2
            "Status",                      // 3
            "Sealed",                      // 4
            "Stats",                       // 5
            "Error",                       // 6
            "StatsDetailed",               // 7
            "ConnectionProfile",           // 8
            "OwnerTimelineArmed",          // 9
            "OwnerTimelinePage",           // 10
            "DurableProgress",             // 11
            "PartitionStats",              // 12
            "NvmeofEpochReleased",         // 13
            "LiveRecords",                 // 14
            "LiveRecovery",                // 15
            "LiveTargetStats",             // 16
            "LiveLeased",                  // 17
            "LiveAdopted",                 // 18
            "LiveExports",                 // 19
            "ReadEvidence",                // 20
            "ProcessResources",            // 21
            "InventoryPage",               // 22
            "CheckTrimGeneration",         // 23
            "TrimGeneration",              // 24
            "FileInventoryPage",           // 25
            "RelocationPage",              // 26
            "ProvisionDatabase",           // 27
            "DropDatabase",                // 28
            "CoordinatorLease",            // 29
            "LiveArchiveReady",            // 30
            "LiveArchiveMap",              // 31
            "RetireArchiveFilesAccepted",  // 32
            "LiveArchiveRetirementStatus", // 33
            "ArchiveRetirementAcked",      // 34
            "ArchiveShardDeleted",         // 35
        ]
    );
}

/// The capture above reads serde's declaration-order list; check that bincode
/// really encodes those indices (fixed-int little-endian u32 tag first).
#[test]
fn bincode_tag_is_the_declaration_index() {
    let encode = |request: &Request| {
        wire_codec(HARD_FRAME_LIMIT)
            .serialize(request)
            .expect("encode request")
    };
    for (request, tag) in [
        (
            Request::Status {
                protocol: PROTOCOL,
                database: None,
            },
            1u32,
        ),
        (Request::PartitionStats, 12),
        (Request::LiveTargetStats, 15),
        (Request::ProcessResources { epoch: 3 }, 23),
        (
            Request::RenewCoordinatorLease {
                authority_epoch: 4,
                holder: [7; 16],
                duration_ms: 5_000,
            },
            31,
        ),
        (
            Request::SessionProbe {
                protocol: PROTOCOL,
                database: Some([9; 16]),
            },
            32,
        ),
    ] {
        assert_eq!(encode(&request)[..4], tag.to_le_bytes());
    }
    let reply = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::Retired(
            crate::distributed::storage::RetirementOutcome::Completed,
        ))
        .expect("encode response");
    assert_eq!(reply[..4], 2u32.to_le_bytes());
    let reply = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::CoordinatorLease { granted_ms: 5_000 })
        .expect("encode response");
    assert_eq!(reply[..4], 29u32.to_le_bytes());
}

/// The retired CheckpointPosition tags stay reserved: request tag 9 and
/// response tag 0 keep their old payload shapes and are never reassigned.
#[test]
fn retired_checkpoint_position_tags_stay_reserved() {
    let request = Request::RetiredCheckpointPosition {
        authority_epoch: 1,
        epoch: 1,
        through: 4096,
    };
    let bytes = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&request)
        .expect("encode retired request");
    assert_eq!(bytes[..4], 9u32.to_le_bytes());
    let reply = Response::RetiredCheckpointPosition {
        database: [0; 16],
        partition: 0,
        epoch: 1,
        durable_end: 4096,
    };
    let bytes = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&reply)
        .expect("encode retired reply");
    assert_eq!(bytes[..4], 0u32.to_le_bytes());
}

/// `ResolveLiveRecords` is keyed by member address alone: tag 14, the authority
/// epoch, then the addresses (`u32` partition, `u64` generation, `u64` offset,
/// `u32` length, fixed width). The tag did not change, so the table above and
/// `PROTOCOL` stay; this pins the payload so a reference-keyed request can never
/// decode as an address list by accident.
#[test]
fn resolve_live_records_carries_member_addresses() {
    use crate::distributed::types::PhysicalValueAddress;
    let members = vec![
        PhysicalValueAddress {
            partition: 1,
            segment_generation: 4,
            offset: 8192,
            len: 96,
        },
        PhysicalValueAddress {
            partition: 1,
            segment_generation: 2,
            offset: 16,
            len: 8,
        },
    ];
    let request = Request::ResolveLiveRecords {
        authority_epoch: 5,
        members: members.clone(),
    };
    let bytes = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&request)
        .expect("encode request");
    assert_eq!(bytes[..4], 14u32.to_le_bytes());
    assert_eq!(bytes[4..12], 5u64.to_le_bytes());
    assert_eq!(bytes[12..20], 2u64.to_le_bytes());
    assert_eq!(bytes.len(), 4 + 8 + 8 + 24 * members.len());
    let decoded: Request = wire_codec(HARD_FRAME_LIMIT)
        .deserialize(&bytes)
        .expect("decode request");
    assert!(matches!(
        decoded,
        Request::ResolveLiveRecords { authority_epoch: 5, members: decoded } if decoded == members
    ));
}

/// The owner-failed error class survives the wire as code 8 and nothing else
/// takes that code: a plain `Other` stays 0, and an unknown future code
/// decodes as `Other` without the flag.
#[test]
fn owner_failed_error_class_round_trips_and_unknown_codes_stay_other() {
    let stopped = TcpError::owner_stopped("owner stopped");
    let wire = WireError::from(&stopped);
    assert_eq!(
        wire.code, 8,
        "owner-stopped maps to the frozen owner-failed code: {wire:?}"
    );
    let decoded = TcpError::from(wire);
    assert!(
        decoded.is_owner_failed(),
        "code 8 decodes to the owner-failed flag"
    );
    assert_eq!(
        decoded.kind(),
        std::io::ErrorKind::Other,
        "code 8 carries no separate ErrorKind"
    );

    let plain = WireError::from(TcpError::new("other"));
    assert_eq!(plain.code, 0, "a plain Other error keeps code 0: {plain:?}");
    assert!(
        !TcpError::from(plain).is_owner_failed(),
        "code 0 is not owner-failed"
    );

    let budget = TcpError::from(WireError {
        code: 9,
        message: "controller budget exhausted".into(),
    });
    assert_eq!(
        budget.kind(),
        std::io::ErrorKind::OutOfMemory,
        "code 9 decodes to the typed budget class"
    );
    assert!(
        !budget.is_owner_failed(),
        "code 9 does not set the owner-failed flag"
    );

    let future = TcpError::from(WireError {
        code: 11,
        message: "future".into(),
    });
    assert_eq!(
        future.kind(),
        std::io::ErrorKind::Other,
        "an unknown code decodes as Other"
    );
    assert!(
        !future.is_owner_failed(),
        "an unknown code does not set the owner-failed flag"
    );
    assert!(
        !future.is_current_file_cap_exhausted(),
        "an unknown code does not set the current-file-cap flag"
    );
}

/// The current-file-cap class survives the wire as code 10, distinct from the
/// RDMA budget's `OutOfMemory` code 9, and restores the typed flag on decode.
#[test]
fn current_file_cap_error_class_round_trips_distinct_from_budget() {
    let cap = TcpError::current_file_cap(crate::distributed::nvmeof::CurrentFileCapExhausted {
        database: [7; 16],
        partition: 3,
        current_files: 2048,
        cap: 2048,
    });
    let wire = WireError::from(&cap);
    assert_eq!(wire.code, 10, "current-file-cap maps to code 10: {wire:?}");
    let decoded = TcpError::from(wire);
    assert!(
        decoded.is_current_file_cap_exhausted(),
        "code 10 restores the current-file-cap flag"
    );
    assert_eq!(
        decoded.kind(),
        std::io::ErrorKind::OutOfMemory,
        "code 10 keeps the OutOfMemory kind"
    );
    assert!(!decoded.is_owner_failed(), "code 10 is not owner-failed");
    assert!(
        decoded
            .to_string()
            .starts_with("current file cap exhausted:"),
        "the message survives the wire: {decoded}"
    );

    let budget = TcpError::from(WireError {
        code: 9,
        message: "controller budget exhausted".into(),
    });
    assert_eq!(
        budget.kind(),
        std::io::ErrorKind::OutOfMemory,
        "code 9 keeps the budget OutOfMemory class"
    );
    assert!(
        !budget.is_current_file_cap_exhausted(),
        "code 9 is never confused with the current-file cap"
    );
}

/// The adoption proof's bytes: fixed little-endian fields, the chain in four.
#[test]
fn live_adopted_bytes_are_frozen() {
    let reply = Response::LiveAdopted(super::LiveAdopted {
        adoption: crate::distributed::nvmeof::live_storage::LiveAdoption {
            token: [7; 16],
            adopted_end: 0x0102,
            receipt_count: 3,
            receipt_digest: 0x0405_0607,
            closed: true,
        },
        next: None,
        profile: super::AdoptProfile {
            frames: 8,
            adopt_ns: 9,
            close_scan_ns: 10,
            close_scan_bytes: 11,
        },
    });
    let bytes = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&reply)
        .expect("encode adoption reply");
    let mut golden = vec![18, 0, 0, 0];
    golden.extend_from_slice(&[7; 16]);
    golden.extend_from_slice(&[2, 1, 0, 0, 0, 0, 0, 0]);
    golden.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
    golden.extend_from_slice(&[7, 6, 5, 4]);
    golden.extend_from_slice(&[1, 0]);
    for field in [8u64, 9, 10, 11] {
        golden.extend_from_slice(&field.to_le_bytes());
    }
    assert_eq!(bytes, golden);
}

/// The probe is an additive tag: decode it back and keep its fields, so an old
/// peer can only fail closed and a new peer binds the same database.
#[test]
fn session_probe_tag_round_trips() {
    let probe = Request::SessionProbe {
        protocol: PROTOCOL,
        database: Some([3; 16]),
    };
    let bytes = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&probe)
        .expect("encode session probe");
    assert_eq!(bytes[..4], 32u32.to_le_bytes(), "the probe appends tag 32");
    let decoded: Request = wire_codec(HARD_FRAME_LIMIT)
        .deserialize(&bytes)
        .expect("decode session probe");
    assert!(matches!(
        decoded,
        Request::SessionProbe {
            protocol: PROTOCOL,
            database: Some(database),
        } if database == [3; 16]
    ));
}
