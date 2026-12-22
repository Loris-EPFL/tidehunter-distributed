use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::key_shape::KeyType;

#[test]
fn live_in_place_encoder_matches_canonical_frames_for_group_shapes() {
    let sizes = [0, 1, 7, 8, 1024, 4088, 4089, 65536];
    let bl = BatchLimits {
        max_operations: 16,
        max_encoded_bytes: 128 * 1024,
    };
    let gl = GroupLimits {
        max_batches: 31,
        max_encoded_bytes: 4 * 1024 * 1024,
    };
    let shape = shape();
    let keyspace = shape.iter_ks().next().unwrap().id();
    for count in [1, 2, 31] {
        // Each uniform size plus one mixed-size group.
        for variant in 0..=sizes.len() {
            let batches: Vec<_> = (0..count)
                .map(|index| {
                    let size = sizes[if variant == sizes.len() {
                        index % sizes.len()
                    } else {
                        variant
                    }];
                    CompleteBatch::new(
                        &shape,
                        BatchId {
                            database: [1; 16],
                            operation: [index as u8; 16],
                        },
                        BatchVersion {
                            epoch: 2,
                            sequence: index as u64,
                        },
                        vec![Mutation::Put {
                            keyspace,
                            key: Bytes::from(vec![index as u8; 32]),
                            value: Bytes::from(vec![index as u8; size]),
                        }],
                        bl,
                    )
                    .unwrap()
                })
                .collect();
            let canonical = CompleteGroup::new_live(&shape, batches.clone(), bl, gl).unwrap();
            let frame = LiveFrame::new(&shape, batches, bl, gl).unwrap();
            let mut encoded = vec![0xa5; frame.len()];
            frame.encode_into(&mut encoded).unwrap();
            assert_eq!(
                encoded,
                canonical.live_frame().unwrap(),
                "count={count} variant={variant}"
            );
            assert_eq!(
                frame.batch_offsets().collect::<Vec<_>>(),
                canonical.batch_offsets()
            );
            let payload = CrcFrame::read_from_slice(&encoded, 0).unwrap();
            let decoded = CompleteGroup::decode_slice(&shape, payload, bl, gl).unwrap();
            assert_eq!(decoded.batch_offsets(), canonical.batch_offsets());
            assert_eq!(decoded.batches().len(), count);
        }
    }
}

#[test]
fn live_in_place_validates_without_taking_an_encoding_buffer() {
    let (bl, gl) = limits();
    let shape = shape();
    let a = batch(1, 1);
    assert!(matches!(
        LiveFrame::new(&shape, vec![a.clone(), a.clone()], bl, gl),
        Err(GroupError::DuplicateIdentity)
    ));
    assert!(matches!(
        LiveFrame::new(&shape, vec![a.clone(), batch(2, 1)], bl, gl),
        Err(GroupError::DuplicateVersion)
    ));
    assert!(matches!(
        LiveFrame::new(
            &shape,
            vec![a.clone()],
            bl,
            GroupLimits {
                max_encoded_bytes: GROUP_HEADER_LEN + 16,
                ..gl
            }
        ),
        Err(GroupError::TooLarge)
    ));
    let frame = LiveFrame::new(&shape, vec![a], bl, gl).unwrap();
    assert_eq!(frame.encode_into(&mut []), Err(GroupError::InvalidFormat));
}

fn shape() -> KeyShape {
    KeyShape::new_single(32, 1, KeyType::uniform(1))
}

fn limits() -> (BatchLimits, GroupLimits) {
    (
        BatchLimits {
            max_operations: 16,
            max_encoded_bytes: 4096,
        },
        GroupLimits {
            max_batches: 8,
            max_encoded_bytes: 32768,
        },
    )
}

fn batch(id: u8, sequence: u64) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().unwrap().id();
    CompleteBatch::new(
        &shape,
        BatchId {
            database: [1; 16],
            operation: [id; 16],
        },
        BatchVersion { epoch: 2, sequence },
        vec![
            Mutation::Put {
                keyspace,
                key: Bytes::from(vec![id; 32]),
                value: Bytes::from(vec![id; 17]),
            },
            Mutation::Delete {
                keyspace,
                key: Bytes::from(vec![id.wrapping_add(1); 32]),
            },
        ],
        limits().0,
    )
    .unwrap()
}

/// FNV-1a 64: a stable fingerprint for golden vectors.
fn fingerprint(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Batches and frames written by the checksum code that hashed every byte at
/// each layer. The bytes include every member checksum, batch digest,
/// member-frame CRC and frame CRC, so equal bytes mean that either code
/// verifies what the other wrote. Lengths lie on both sides of the limit at
/// which a known CRC is combined instead of hashed again.
#[test]
fn golden_batches_and_frames_keep_their_bytes() {
    let shape = shape();
    let keyspace = shape.iter_ks().next().unwrap().id();
    let bytes = |len: usize, seed: u8| {
        let bytes: Vec<u8> = (0..len)
            .map(|i| seed.wrapping_add((i * 7 + i / 251) as u8))
            .collect();
        Bytes::from(bytes)
    };
    let put = |len: usize, seed: u8| Mutation::Put {
        keyspace,
        key: bytes(32, seed),
        value: bytes(len, seed),
    };
    let delete = |seed: u8| Mutation::Delete {
        keyspace,
        key: bytes(32, seed),
    };
    let members = vec![
        vec![put(0, 1)],
        vec![put(17, 2)],
        vec![put(511, 3)],
        vec![put(1024, 4)],
        vec![put(4096, 5)],
        vec![put(4095, 6)],
        vec![put(16_384, 7)],
        vec![put(70_000, 8)],
        vec![put(4096, 9), delete(10), put(10, 11), put(65_536, 12)],
        vec![put(40, 13), delete(14)],
        vec![Mutation::DropCells {
            keyspace,
            first_cell: crate::cell::CellId::Integer(0),
            last_cell: crate::cell::CellId::Integer(0),
        }],
    ];
    let batch_limits = BatchLimits {
        max_operations: 16,
        max_encoded_bytes: 1 << 20,
    };
    let group_limits = GroupLimits {
        max_batches: 8,
        max_encoded_bytes: 4 << 20,
    };
    let batches: Vec<_> = members
        .into_iter()
        .enumerate()
        .map(|(index, mutations)| {
            CompleteBatch::new(
                &shape,
                BatchId {
                    database: [3; 16],
                    operation: [index as u8 + 1; 16],
                },
                BatchVersion {
                    epoch: 5,
                    sequence: index as u64,
                },
                mutations,
                batch_limits,
            )
            .unwrap()
        })
        .collect();
    let mut got: Vec<(usize, u64)> = batches
        .iter()
        .map(|batch| (batch.encoded().len(), fingerprint(batch.encoded())))
        .collect();
    for range in [0..1, 1..4, 4..7, 7..8, 8..11] {
        for exact in [false, true] {
            let group = batches[range.clone()].to_vec();
            let frame = if exact {
                LiveFrame::new_exact(&shape, group, batch_limits, group_limits)
            } else {
                LiveFrame::new(&shape, group, batch_limits, group_limits)
            }
            .unwrap();
            let mut encoded = vec![0xa5; frame.len()];
            frame.encode_into(&mut encoded).unwrap();
            got.push((encoded.len(), fingerprint(&encoded)));
        }
    }
    assert_eq!(got, GOLDEN, "{got:#018x?}");
}

/// Written by `14e98f8d`: the batches, then per group the block and the packed
/// frame.
const GOLDEN: [(usize, u64); 21] = [
    (140, 0x91c6_93ab_869c_3a5f),
    (157, 0xa3ce_8023_8cab_dd15),
    (651, 0xc8bd_2308_99fe_f4f3),
    (1164, 0x06cd_e94c_6c2c_1834),
    (4236, 0xcce9_72d7_b4f0_2114),
    (4235, 0xb3e4_cfac_8ebd_fa1e),
    (16524, 0x17a2_11e2_5db0_9650),
    (70140, 0x127c_11d3_b8ef_779a),
    (69912, 0xe8ed_c55f_0e4e_8f75),
    (222, 0x2d73_4404_8598_d8ad),
    (124, 0xebf0_9e6f_cc25_e209),
    (4096, 0x1eae_0d41_5ce5_9114),
    (176, 0x5513_f90a_a32c_2829),
    (4096, 0x5a68_2f9e_36f0_606c),
    (2032, 0xdab6_a9b3_f4c4_2ce6),
    (28672, 0x2daa_1a41_5f49_be69),
    (25056, 0x62ac_69fc_3c62_563d),
    (73728, 0x4c74_717e_3433_64f1),
    (70176, 0x71d4_54e3_4cfd_d44a),
    (73728, 0x41ae_6651_11ee_81fd),
    (70312, 0xf309_32aa_0346_fd4b),
];

#[test]
fn live_group_is_canonical_and_crc_covers_padding() {
    let (bl, gl) = limits();
    let batches = vec![batch(3, 2), batch(4, 1)];
    let ordinary = CompleteGroup::new(&shape(), batches.clone(), bl, gl).unwrap();
    let live = CompleteGroup::new_live(&shape(), batches, bl, gl).unwrap();
    assert_eq!(ordinary.batch_offsets(), live.batch_offsets());
    let frame = live.live_frame().unwrap();
    assert_eq!(frame.len() % LIVE_BLOCK_SIZE, 0);
    let payload = CrcFrame::read_from_slice(&frame, 0).unwrap();
    let recovered = CompleteGroup::decode(&shape(), payload.to_vec().into(), bl, gl).unwrap();
    assert_eq!(recovered.batch_offsets(), live.batch_offsets());
    let mut bad = payload.to_vec();
    *bad.last_mut().unwrap() = 1;
    assert_eq!(
        CompleteGroup::decode(&shape(), bad.into(), bl, gl).unwrap_err(),
        GroupError::InvalidPadding
    );
    let mut bad = payload.to_vec();
    bad[11] = 13;
    assert_eq!(
        CompleteGroup::decode(&shape(), bad.into(), bl, gl).unwrap_err(),
        GroupError::InvalidFormat
    );
    let mut bad = payload.to_vec();
    bad.extend_from_slice(&[0; LIVE_BLOCK_SIZE]);
    assert_eq!(
        CompleteGroup::decode(&shape(), bad.into(), bl, gl).unwrap_err(),
        GroupError::TrailingBytes
    );
    let mut torn = frame;
    *torn.last_mut().unwrap() = 1;
    assert!(CrcFrame::read_from_slice(&torn, 0).is_err());
    assert!(ordinary.live_frame().is_err());
    let small = GroupLimits {
        max_encoded_bytes: 1024,
        ..gl
    };
    let small_live = CompleteGroup::new_live(&shape(), vec![batch(3, 2)], bl, small).unwrap();
    assert!(small_live.encoded().len() > small.max_encoded_bytes);
    CompleteGroup::decode(&shape(), small_live.encoded().clone(), bl, small).unwrap();
}

#[test]
fn complete_group_roundtrips_and_exposes_native_inner_frames() {
    let (batch_limits, group_limits) = limits();
    // Physical grouping does not reorder logical versions or duplicate keys.
    let batches = vec![batch(3, 2), batch(4, 1)];
    let expected_size = CompleteGroup::encoded_len_for_batches(&batches).unwrap();
    let group = CompleteGroup::new(&shape(), batches, batch_limits, group_limits).unwrap();
    assert_eq!(group.encoded().len(), expected_size);
    let outer = CrcFrame::new(&group);
    let payload = CrcFrame::read_from_slice(outer.as_ref(), 0).unwrap();
    let recovered = CompleteGroup::decode(
        &shape(),
        Bytes::from(payload.to_vec()),
        batch_limits,
        group_limits,
    )
    .unwrap();
    for (i, offset) in recovered.batch_offsets().iter().enumerate() {
        assert_eq!(offset % 8, 0);
        let inner =
            CrcFrame::read_from_slice(outer.as_ref(), *offset as usize + FRAME_HEADER_LEN).unwrap();
        assert_eq!(inner, recovered.batches()[i].encoded().as_ref());
        assert_eq!(recovered.batches()[i].digest(), group.batches()[i].digest());
        assert_eq!(
            recovered.batches()[i].mutations(),
            group.batches()[i].mutations()
        );
    }
}

#[test]
fn direct_member_encoding_is_byte_identical_to_native_crc_frames() {
    let (batch_limits, group_limits) = limits();
    let keyspace = shape().iter_ks().next().unwrap().id();
    let batches: Vec<_> = [0, 1, 7, 8, 127, 128, 1024]
        .into_iter()
        .enumerate()
        .map(|(n, len)| {
            CompleteBatch::new(
                &shape(),
                BatchId {
                    database: [1; 16],
                    operation: [n as u8; 16],
                },
                BatchVersion {
                    epoch: 2,
                    sequence: n as u64,
                },
                vec![Mutation::Put {
                    keyspace,
                    key: vec![n as u8; 32].into(),
                    value: vec![n as u8; len].into(),
                }],
                batch_limits,
            )
            .unwrap()
        })
        .collect();
    let group = CompleteGroup::new(&shape(), batches, batch_limits, group_limits).unwrap();
    let mut expected = BytesMut::new();
    expected.put_slice(MAGIC);
    expected.put_u16(FORMAT_VERSION);
    expected.put_u16(0);
    expected.put_u32(group.batches().len() as u32);
    for batch in group.batches() {
        expected.put_slice(CrcFrame::new(batch).as_ref());
        expected.resize(align(expected.len()).unwrap(), 0);
    }
    assert_eq!(group.encoded().as_ref(), expected.as_ref());
    let recovered = CompleteGroup::decode(
        &shape(),
        group.encoded().clone(),
        batch_limits,
        group_limits,
    )
    .unwrap();
    for (actual, expected) in recovered.batches().iter().zip(group.batches()) {
        assert_eq!(actual.mutations(), expected.mutations());
        assert_eq!(actual.digest(), expected.digest());
    }
}

#[test]
fn decoded_group_detaches_arbitrary_mapped_backing_before_validation() {
    use std::io::{Seek, SeekFrom, Write};
    let (bl, gl) = limits();
    let original = CompleteGroup::new(&shape(), vec![batch(3, 1)], bl, gl).unwrap();
    let temp = tempdir::TempDir::new("group-owned-decode").unwrap();
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(temp.path().join("input"))
        .unwrap();
    file.write_all(original.encoded()).unwrap();
    file.sync_all().unwrap();
    // SAFETY: the mapping's backing length is fixed for this whole test.
    let map = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };
    let mapped = Bytes::from_owner(map);
    let decoded = CompleteGroup::decode(&shape(), mapped.clone(), bl, gl).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    assert_eq!(mapped[0], b'X');
    assert_eq!(decoded.encoded(), original.encoded());
    assert_eq!(
        decoded.batches()[0].mutations(),
        original.batches()[0].mutations()
    );
    assert!(CompleteGroup::decode(&shape(), mapped, bl, gl).is_err());
}

#[test]
fn every_outer_and_inner_truncation_rejects_partial_group() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    let mut old_group = group.encoded().to_vec();
    old_group[..8].copy_from_slice(b"THGROUP1");
    assert_eq!(
        CompleteGroup::decode(&shape(), old_group.into(), bl, gl).unwrap_err(),
        GroupError::InvalidFormat
    );
    let outer = CrcFrame::new(&group);
    for cut in 0..outer.as_ref().len() {
        assert!(
            CrcFrame::read_from_slice(&outer.as_ref()[..cut], 0).is_err(),
            "outer cut {cut}"
        );
    }
    for cut in 0..group.encoded().len() {
        assert!(
            CompleteGroup::decode(&shape(), group.encoded().slice(..cut), bl, gl).is_err(),
            "inner cut {cut}"
        );
    }
}

#[test]
fn identity_version_epoch_and_capacity_validation_happens_before_emit() {
    let (bl, gl) = limits();
    let b = batch(3, 1);
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone(), b.clone()], bl, gl).unwrap_err(),
        GroupError::DuplicateIdentity
    );
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone(), batch(4, 1)], bl, gl).unwrap_err(),
        GroupError::DuplicateVersion
    );
    let tiny = GroupLimits {
        max_encoded_bytes: CompleteGroup::encoded_len_for_batches(std::slice::from_ref(&b))
            .unwrap()
            - 1,
        ..gl
    };
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone()], bl, tiny).unwrap_err(),
        GroupError::TooLarge
    );
    assert_eq!(
        CompleteGroup::new(&shape(), vec![], bl, gl).unwrap_err(),
        GroupError::InvalidBatchCount
    );
    assert_eq!(
        CompleteGroup::new(
            &shape(),
            vec![b.clone(), batch(4, 2)],
            bl,
            GroupLimits {
                max_batches: 1,
                ..gl
            }
        )
        .unwrap_err(),
        GroupError::InvalidBatchCount
    );
    let wrong = CompleteBatch::new(
        &shape(),
        BatchId {
            database: [2; 16],
            operation: [4; 16],
        },
        BatchVersion {
            epoch: 2,
            sequence: 2,
        },
        b.mutations().to_vec(),
        bl,
    )
    .unwrap();
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b, wrong], bl, gl).unwrap_err(),
        GroupError::MixedAuthority
    );
    assert!(CompleteGroup::encoded_member_len(usize::MAX).is_err());
}

#[test]
fn immutable_members_are_revalidated_against_storage_schema_and_limits() {
    let (bl, gl) = limits();
    let b = batch(3, 1);
    let wrong_shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    assert!(matches!(
        CompleteGroup::new(&wrong_shape, vec![b.clone()], bl, gl),
        Err(GroupError::Batch(CodecError::InvalidKeyLength { .. }))
    ));
    let fewer = BatchLimits {
        max_operations: 1,
        ..bl
    };
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone()], fewer, gl).unwrap_err(),
        GroupError::Batch(CodecError::InvalidOperationCount)
    );
    let smaller = BatchLimits {
        max_encoded_bytes: b.encoded().len() - 1,
        ..bl
    };
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b], smaller, gl).unwrap_err(),
        GroupError::Batch(CodecError::TooLarge)
    );

    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    group.validate_for(&shape(), bl, gl).unwrap();
    assert!(matches!(
        group.validate_for(&wrong_shape, bl, gl),
        Err(GroupError::Batch(CodecError::InvalidKeyLength { .. }))
    ));
    assert_eq!(
        group.validate_for(
            &shape(),
            bl,
            GroupLimits {
                max_batches: 1,
                ..gl
            }
        ),
        Err(GroupError::InvalidBatchCount)
    );
    assert_eq!(
        group.validate_for(
            &shape(),
            bl,
            GroupLimits {
                max_encoded_bytes: group.encoded().len() - 1,
                ..gl
            }
        ),
        Err(GroupError::TooLarge)
    );
    assert_eq!(
        group.validate_for(&shape(), fewer, gl),
        Err(GroupError::Batch(CodecError::InvalidOperationCount))
    );
}

#[test]
fn corruption_rejected_even_with_recomputed_outer_crc() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    // Corruption of every byte must fail either group structure, member CRC,
    // digest or canonical padding even if a caller recomputes the outer CRC.
    for index in 0..group.encoded().len() {
        let mut bytes = group.encoded().to_vec();
        bytes[index] ^= 0x80;
        assert!(
            CompleteGroup::decode(&shape(), Bytes::from(bytes), bl, gl).is_err(),
            "byte {index}"
        );
    }
    let mut trailing = group.encoded().to_vec();
    trailing.extend_from_slice(&[0; 8]);
    assert_eq!(
        CompleteGroup::decode(&shape(), Bytes::from(trailing), bl, gl).unwrap_err(),
        GroupError::TrailingBytes
    );
}

#[test]
fn borrowed_and_owned_group_decoders_enforce_identical_validation() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new_live(&shape(), vec![batch(1, 1)], bl, gl).unwrap();
    let valid = group.encoded().to_vec();
    let mut bad_crc = valid.clone();
    bad_crc[GROUP_HEADER_LEN + 8] ^= 1;
    let mut bad_padding = valid.clone();
    *bad_padding.last_mut().unwrap() = 1;
    let mut trailing = valid.clone();
    trailing.push(0);
    for (bytes, error) in [
        (valid, None),
        (bad_crc, Some(GroupError::InvalidMemberFrame)),
        (bad_padding, Some(GroupError::InvalidPadding)),
        (trailing, Some(GroupError::TrailingBytes)),
    ] {
        let borrowed = CompleteGroup::decode_slice(&shape(), &bytes, bl, gl);
        let owned = CompleteGroup::decode(&shape(), Bytes::from(bytes), bl, gl);
        match error {
            Some(error) => {
                assert_eq!(borrowed.unwrap_err(), error);
                assert_eq!(owned.unwrap_err(), error);
            }
            None => assert_eq!(borrowed.unwrap().encoded(), owned.unwrap().encoded()),
        }
    }
}

#[test]
fn immutable_groups_can_be_decoded_concurrently() {
    let (bl, gl) = limits();
    let group = std::sync::Arc::new(
        CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap(),
    );
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let group = group.clone();
            scope.spawn(move || {
                for _ in 0..16 {
                    let decoded =
                        CompleteGroup::decode(&shape(), group.encoded().clone(), bl, gl).unwrap();
                    assert_eq!(decoded.batches()[1].digest(), group.batches()[1].digest());
                }
            });
        }
    });
}

/// The header length check lives in `decode_owned`, the function that indexes
/// the fixed header windows, so every entry point rejects short payloads.
#[test]
fn payloads_shorter_than_the_group_header_are_truncated() {
    let (bl, gl) = limits();
    for length in [0, 1, GROUP_HEADER_LEN - 1] {
        let bytes = vec![0u8; length];
        assert_eq!(
            CompleteGroup::decode_slice(&shape(), &bytes, bl, gl).unwrap_err(),
            GroupError::Truncated
        );
        assert_eq!(
            CompleteGroup::decode(&shape(), Bytes::from(bytes.clone()), bl, gl).unwrap_err(),
            GroupError::Truncated
        );
        assert_eq!(
            CompleteGroup::decode_owned(&shape(), Bytes::from(bytes), bl, gl).unwrap_err(),
            GroupError::Truncated
        );
    }
}

/// The former decode path: detach the group payload, then decode each member
/// through `CompleteBatch::decode`, which copies the member out of the frame.
fn copied_member_decode(shape: &KeyShape, payload: &[u8], bl: BatchLimits) -> Vec<CompleteBatch> {
    let count = u32::from_be_bytes([payload[12], payload[13], payload[14], payload[15]]) as usize;
    let mut offset = GROUP_HEADER_LEN;
    let mut members = Vec::with_capacity(count);
    for _ in 0..count {
        let encoded = CrcFrame::read_from_slice(payload, offset).expect("member frame");
        let end = offset + FRAME_HEADER_LEN + encoded.len();
        members.push(
            CompleteBatch::decode(shape, Bytes::from(encoded.to_vec()), bl).expect("member decode"),
        );
        offset = (end + 7) & !7;
    }
    members
}

/// The zero-copy group decoder must return exactly what the copying path
/// returned, for every group shape, and each batch must be a slice of the
/// group payload rather than a fresh allocation.
#[test]
fn owned_decode_is_byte_identical_to_the_copied_member_path() {
    let bl = BatchLimits {
        max_operations: 8,
        max_encoded_bytes: 256 * 1024,
    };
    let gl = GroupLimits {
        max_batches: 32,
        max_encoded_bytes: 4 * 1024 * 1024,
    };
    let shape = shape();
    let keyspace = shape.iter_ks().next().unwrap().id();
    let mut checked = 0usize;
    for count in [1usize, 2, 5, 31] {
        for value_len in [0usize, 1, 7, 8, 1023, 4088, 4089, 65535] {
            let batches: Vec<_> = (0..count)
                .map(|index| {
                    CompleteBatch::new(
                        &shape,
                        BatchId {
                            database: [1; 16],
                            operation: [index as u8; 16],
                        },
                        BatchVersion {
                            epoch: 2,
                            sequence: index as u64,
                        },
                        vec![
                            Mutation::Put {
                                keyspace,
                                key: Bytes::from(vec![index as u8; 32]),
                                value: Bytes::from(vec![index as u8; value_len]),
                            },
                            Mutation::Delete {
                                keyspace,
                                key: Bytes::from(vec![(index as u8).wrapping_add(1); 32]),
                            },
                        ],
                        bl,
                    )
                    .unwrap()
                })
                .collect();
            for live in [false, true] {
                let group = if live {
                    CompleteGroup::new_live(&shape, batches.clone(), bl, gl).unwrap()
                } else {
                    CompleteGroup::new(&shape, batches.clone(), bl, gl).unwrap()
                };
                let payload = group.encoded().as_ref().to_vec();
                let copied = copied_member_decode(&shape, &payload, bl);
                assert!(
                    group
                        .encoded()
                        .range_of_slice(copied[0].encoded().as_ref())
                        .is_none(),
                    "the copying oracle must not share the group owner: count={count} value_len={value_len} live={live}"
                );
                let owned =
                    CompleteGroup::decode_owned(&shape, Bytes::from(payload), bl, gl).unwrap();
                let context = format!("count={count} value_len={value_len} live={live}");
                assert_eq!(
                    owned.batch_offsets(),
                    group.batch_offsets(),
                    "member offsets changed for {context}"
                );
                assert_eq!(
                    owned.batches().len(),
                    copied.len(),
                    "member count changed for {context}"
                );
                for (index, (decoded, copied)) in owned.batches().iter().zip(&copied).enumerate() {
                    let context = format!("batch {index} of {context}");
                    assert_eq!(decoded.id(), copied.id(), "identity changed for {context}");
                    assert_eq!(
                        decoded.version(),
                        copied.version(),
                        "version changed for {context}"
                    );
                    assert_eq!(
                        decoded.digest(),
                        copied.digest(),
                        "digest changed for {context}"
                    );
                    assert_eq!(
                        decoded.mutations(),
                        copied.mutations(),
                        "mutations changed for {context}"
                    );
                    assert_eq!(
                        decoded.encoded().as_ref(),
                        copied.encoded().as_ref(),
                        "payload bytes changed for {context}"
                    );
                    assert!(
                        owned
                            .encoded()
                            .range_of_slice(decoded.encoded().as_ref())
                            .is_some(),
                        "batch payload must slice the group owner, not copy: {context}"
                    );
                }
                checked += 1;
            }
        }
    }
    assert!(checked >= 64, "corpus too small: {checked} groups");
}

/// The owned decoder keeps every check the copying decoder had: a corrupted
/// member must be rejected even when the caller already handed over the bytes.
#[test]
fn owned_decode_rejects_every_corrupted_member_byte() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    let payload = group.encoded().as_ref().to_vec();
    for index in 0..payload.len() {
        let mut bytes = payload.clone();
        bytes[index] ^= 0x80;
        assert!(
            CompleteGroup::decode_owned(&shape(), Bytes::from(bytes), bl, gl).is_err(),
            "byte {index} of the group payload must be rejected"
        );
    }
}

/// The per-batch digest check still runs on the zero-copy path. The stored
/// digest is repaired underneath a recomputed inner frame CRC, so only the
/// digest can catch the corruption.
#[test]
fn owned_decode_still_checks_the_stored_member_digest() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1)], bl, gl).unwrap();
    let mut payload = group.encoded().as_ref().to_vec();
    let member = group.batch_offsets()[0] as usize;
    let batch_start = member + FRAME_HEADER_LEN;
    // Batch header: magic(8) + format(2) + reserved(2) + identity(32) +
    // version(16) + count(4) before the 32-byte stored digest.
    let digest = batch_start + 64;
    payload[digest] ^= 1;
    let batch_end = batch_start + group.batches()[0].encoded().len();
    let crc = crc32fast::hash(&payload[batch_start..batch_end]);
    payload[member + 4..member + 8].copy_from_slice(&crc.to_be_bytes());
    assert!(
        matches!(
            CompleteGroup::decode_owned(&shape(), Bytes::from(payload), bl, gl),
            Err(GroupError::Batch(CodecError::DigestMismatch))
        ),
        "a corrupted stored member digest must fail the owned decode path"
    );
}
