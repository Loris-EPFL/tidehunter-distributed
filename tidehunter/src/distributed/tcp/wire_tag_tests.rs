//! Frozen owner-protocol wire tags. Bincode encodes an enum variant as its
//! declaration index, so the ordered variant list below *is* the tag table.
//! Changing it requires a protocol bump.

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
fn request_tags_are_frozen() {
    assert_eq!(PROTOCOL, 62);
    assert_eq!(
        variants::<Request>(),
        [
            "RetirementFiles",                 // 0
            "Status",                          // 1
            "Fence",                           // 2
            "Seal",                            // 3
            "ConnectionProfile",               // 4
            "OwnerTimelineArm",                // 5
            "OwnerTimelineFetch",              // 6
            "RetireWalFiles",                  // 7
            "DurableProgress",                 // 8
            "PartitionStats",                  // 9
            "ReleaseLiveEpochPin",             // 10
            "ResolveLiveRecords",              // 11
            "LiveTargetStats",                 // 12
            "ShutdownLiveTarget",              // 13
            "LeaseLiveExtent",                 // 14
            "AdoptLiveExtent",                 // 15
            "OpenLiveExports",                 // 16
            "PreleaseLiveExtent",              // 17
            "ReplayLiveWal",                   // 18
            "InventoryPage",                   // 19
            "CheckTrimGeneration",             // 20
            "TrimGeneration",                  // 21
            "FileInventoryPage",               // 22
            "RelocationPage",                  // 23
            "ProvisionDatabase",               // 24
            "DropDatabase",                    // 25
            "RenewCoordinatorLease",           // 26
            "SessionProbe",                    // 27
            "OpenLiveArchive",                 // 28
            "LiveArchiveMapPage",              // 29
            "RetireArchiveFiles",              // 30
            "LiveArchiveRetirementStatus",     // 31
            "AckArchiveRetirement",            // 32
            "DeleteArchiveShard",              // 33
            "WaitLiveArchiveRetirementStatus", // 34
        ]
    );
}

#[test]
fn response_tags_are_frozen() {
    assert_eq!(
        variants::<Response>(),
        [
            "RetirementFiles",             // 0
            "Retired",                     // 1
            "Status",                      // 2
            "Sealed",                      // 3
            "Error",                       // 4
            "ConnectionProfile",           // 5
            "OwnerTimelineArmed",          // 6
            "OwnerTimelinePage",           // 7
            "DurableProgress",             // 8
            "PartitionStats",              // 9
            "NvmeofEpochReleased",         // 10
            "LiveRecords",                 // 11
            "LiveRecovery",                // 12
            "LiveTargetStats",             // 13
            "LiveLeased",                  // 14
            "LiveAdopted",                 // 15
            "LiveExports",                 // 16
            "InventoryPage",               // 17
            "CheckTrimGeneration",         // 18
            "TrimGeneration",              // 19
            "FileInventoryPage",           // 20
            "RelocationPage",              // 21
            "ProvisionDatabase",           // 22
            "DropDatabase",                // 23
            "CoordinatorLease",            // 24
            "LiveArchiveReady",            // 25
            "LiveArchiveMap",              // 26
            "RetireArchiveFilesAccepted",  // 27
            "LiveArchiveRetirementStatus", // 28
            "ArchiveRetirementAcked",      // 29
            "ArchiveShardDeleted",         // 30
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
        (Request::PartitionStats, 9),
        (Request::LiveTargetStats, 12),
        (
            Request::RenewCoordinatorLease {
                authority_epoch: 4,
                holder: [7; 16],
                duration_ms: 5_000,
            },
            26,
        ),
        (
            Request::SessionProbe {
                protocol: PROTOCOL,
                database: Some([9; 16]),
            },
            27,
        ),
    ] {
        assert_eq!(encode(&request)[..4], tag.to_le_bytes());
    }
    let reply = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::Retired(
            crate::distributed::storage::RetirementOutcome::Completed,
        ))
        .expect("encode response");
    assert_eq!(reply[..4], 1u32.to_le_bytes());
    let reply = wire_codec(HARD_FRAME_LIMIT)
        .serialize(&Response::CoordinatorLease { granted_ms: 5_000 })
        .expect("encode response");
    assert_eq!(reply[..4], 24u32.to_le_bytes());
}

/// `ResolveLiveRecords` is keyed by member address alone: the tag, the authority
/// epoch, then the addresses (`u32` partition, `u64` generation, `u64` offset,
/// `u32` length, fixed width). This pins the payload so a reference-keyed request
/// can never decode as an address list by accident.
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
    assert_eq!(bytes[..4], 11u32.to_le_bytes());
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
    let mut golden = vec![15, 0, 0, 0];
    golden.extend_from_slice(&[7; 16]);
    golden.extend_from_slice(&[2, 1, 0, 0, 0, 0, 0, 0]);
    golden.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0]);
    golden.extend_from_slice(&[7, 6, 5, 4]);
    golden.push(1);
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
    assert_eq!(bytes[..4], 27u32.to_le_bytes());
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
