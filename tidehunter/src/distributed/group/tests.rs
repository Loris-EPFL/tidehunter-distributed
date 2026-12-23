use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::types::{BatchId, BatchVersion};
use crate::key_shape::KeyType;

/// Log offset the test frames are written at.
const OFFSET: u64 = 4096;

fn stream() -> Stream {
    Stream {
        database: [1; 16],
        partition: 0,
        epoch: 2,
    }
}

/// The frame of `group` at `OFFSET` of `stream()`.
fn frame_of(group: &CompleteGroup) -> Vec<u8> {
    let mut frame = vec![0xa5; group.len()];
    group.encode_into(&stream(), OFFSET, &mut frame).unwrap();
    frame
}

fn decode(
    shape: &KeyShape,
    frame: impl Into<Bytes>,
    bl: BatchLimits,
    gl: GroupLimits,
) -> Result<CompleteGroup, GroupError> {
    CompleteGroup::decode(shape, &stream(), OFFSET, frame.into(), bl, gl)
}

#[test]
fn live_frame_encoder_matches_the_sealed_copy_for_group_shapes() {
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
                    let version = BatchVersion {
                        epoch: 2,
                        sequence: index as u64,
                    };
                    CompleteBatch::new(
                        &shape,
                        BatchId::of_version([1; 16], version),
                        version,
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
            let context = format!("count={count} variant={variant}");
            let group = CompleteGroup::new(&shape, batches.clone(), bl, gl).unwrap();
            let frame = LiveFrame::new(&shape, batches, bl, gl).unwrap();
            let mut encoded = vec![0xa5; frame.len()];
            frame.encode_into(&stream(), OFFSET, &mut encoded).unwrap();
            assert_eq!(encoded, frame_of(&group), "{context}");
            // A copy lane places each batch; sealing adds the rest.
            let mut sealed = vec![0xa5; frame.len()];
            for (batch, offset) in frame.batches().iter().zip(frame.batch_offsets()) {
                let offset = offset as usize;
                sealed[offset..offset + batch.encoded().len()].copy_from_slice(batch.encoded());
            }
            frame
                .seal_prefilled(&stream(), OFFSET, &mut sealed)
                .unwrap();
            assert_eq!(sealed, encoded, "{context}");
            assert_eq!(
                frame.batch_offsets().collect::<Vec<_>>(),
                group.batch_offsets(),
                "{context}"
            );
            let decoded = decode(&shape, encoded, bl, gl).unwrap();
            assert_eq!(decoded.batch_offsets(), group.batch_offsets(), "{context}");
            assert_eq!(decoded.batches().len(), count, "{context}");
        }
    }
}

#[test]
fn live_frame_validates_without_taking_an_encoding_buffer() {
    let (bl, gl) = limits();
    let shape = shape();
    let a = batch(1, 1);
    assert!(matches!(
        LiveFrame::new(&shape, vec![a.clone(), a.clone()], bl, gl),
        Err(GroupError::Order)
    ));
    assert!(matches!(
        LiveFrame::new(&shape, vec![a.clone(), batch(2, 1)], bl, gl),
        Err(GroupError::Order)
    ));
    assert!(matches!(
        LiveFrame::new(&shape, vec![batch(1, 2), a.clone()], bl, gl),
        Err(GroupError::Order)
    ));
    assert!(matches!(
        LiveFrame::new(
            &shape,
            vec![a.clone()],
            bl,
            GroupLimits {
                max_encoded_bytes: 16,
                ..gl
            }
        ),
        Err(GroupError::TooLarge)
    ));
    let frame = LiveFrame::new(&shape, vec![a], bl, gl).unwrap();
    assert_eq!(
        frame.encode_into(&stream(), OFFSET, &mut []),
        Err(GroupError::InvalidFormat)
    );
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

/// A put and a delete whose bytes are seeded by `seed`, in epoch 2.
fn batch(seed: u8, sequence: u64) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().unwrap().id();
    let version = BatchVersion { epoch: 2, sequence };
    CompleteBatch::new(
        &shape,
        BatchId::of_version([1; 16], version),
        version,
        vec![
            Mutation::Put {
                keyspace,
                key: Bytes::from(vec![seed; 32]),
                value: Bytes::from(vec![seed; 17]),
            },
            Mutation::Delete {
                keyspace,
                key: Bytes::from(vec![seed.wrapping_add(1); 32]),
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

/// The bytes of batches and of the frames that hold them, record CRCs and
/// frame CRCs included: a change of either breaks reading an existing log.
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
            let version = BatchVersion {
                epoch: 2,
                sequence: index as u64,
            };
            CompleteBatch::new(
                &shape,
                BatchId::of_version([1; 16], version),
                version,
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
        let group = batches[range].to_vec();
        let frame = LiveFrame::new(&shape, group, batch_limits, group_limits).unwrap();
        let mut encoded = vec![0xa5; frame.len()];
        frame.encode_into(&stream(), OFFSET, &mut encoded).unwrap();
        got.push((encoded.len(), fingerprint(&encoded)));
    }
    assert_eq!(got, GOLDEN, "{got:#018x?}");
}

/// The batches, then the frame of each group.
const GOLDEN: [(usize, u64); 16] = [
    (56, 0x96dc_ac5d_4017_39a2),
    (73, 0xc6a3_2983_2803_9e27),
    (567, 0x9550_55c3_21b6_e9be),
    (1080, 0x94fe_b40a_843d_52bb),
    (4152, 0x9dae_0248_488e_32d3),
    (4151, 0x781e_ce0c_67eb_1705),
    (16440, 0xb35b_9b9b_2912_7fa4),
    (70056, 0x5b7e_bc1a_3314_736f),
    (69828, 0xbeb5_e12e_db39_1923),
    (138, 0x4dec_b49b_caee_133e),
    (40, 0x9b4c_ecb8_70e0_70dd),
    (64, 0x04cd_882a_2aea_dd82),
    (1736, 0x4c1a_3d41_abe7_5d4f),
    (24752, 0xef00_0c27_a5f1_b3c2),
    (70064, 0x2aa9_81fb_9454_724e),
    (70024, 0xf512_5dbd_7be6_d67a),
];

#[test]
fn complete_group_frame_is_the_batches_padded_at_their_offsets() {
    let (batch_limits, group_limits) = limits();
    let batches = vec![batch(3, 1), batch(4, 2)];
    let body_len = CompleteGroup::encoded_len_for_batches(&batches).unwrap();
    let group = CompleteGroup::new(&shape(), batches, batch_limits, group_limits).unwrap();
    assert_eq!(group.len(), FRAME_HEADER_LEN + body_len);
    let frame = frame_of(&group);
    let mut body = Vec::new();
    for batch in group.batches() {
        body.extend_from_slice(batch.encoded());
        body.resize(body.len().next_multiple_of(8), 0);
    }
    assert_eq!(&frame[..4], &(body_len as u32).to_be_bytes());
    assert_eq!(&frame[FRAME_HEADER_LEN..], body.as_slice());
    let recovered = decode(&shape(), frame.clone(), batch_limits, group_limits).unwrap();
    assert_eq!(recovered.batches().len(), group.batches().len());
    for (i, offset) in recovered.batch_offsets().iter().enumerate() {
        let offset = *offset as usize;
        assert_eq!(offset % 8, 0);
        let batch = group.batches()[i].encoded();
        assert_eq!(&frame[offset..offset + batch.len()], batch.as_ref());
        assert_eq!(recovered.batches()[i].id(), group.batches()[i].id());
        assert_eq!(
            recovered.batches()[i].mutations(),
            group.batches()[i].mutations()
        );
    }
}

#[test]
fn every_truncation_rejects_partial_group() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    let frame = Bytes::from(frame_of(&group));
    for cut in 0..frame.len() {
        assert!(
            decode(&shape(), frame.slice(..cut), bl, gl).is_err(),
            "cut {cut}"
        );
    }
}

#[test]
fn order_epoch_and_capacity_validation_happens_before_emit() {
    let (bl, gl) = limits();
    let b = batch(3, 1);
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone(), b.clone()], bl, gl).unwrap_err(),
        GroupError::Order
    );
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone(), batch(4, 1)], bl, gl).unwrap_err(),
        GroupError::Order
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
    let version = BatchVersion {
        epoch: 3,
        sequence: 2,
    };
    let other_epoch = CompleteBatch::new(
        &shape(),
        BatchId::of_version([1; 16], version),
        version,
        b.mutations().to_vec(),
        bl,
    )
    .unwrap();
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b.clone(), other_epoch], bl, gl).unwrap_err(),
        GroupError::Order
    );
    let version = BatchVersion {
        epoch: 2,
        sequence: 2,
    };
    let other_database = CompleteBatch::new(
        &shape(),
        BatchId::of_version([2; 16], version),
        version,
        b.mutations().to_vec(),
        bl,
    )
    .unwrap();
    assert_eq!(
        CompleteGroup::new(&shape(), vec![b, other_database], bl, gl).unwrap_err(),
        GroupError::Order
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
                max_encoded_bytes: group.len() - FRAME_HEADER_LEN - 1,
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
fn group_decoder_reports_each_defect() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(1, 1)], bl, gl).unwrap();
    let valid = frame_of(&group);
    // The batch ends off the 8-byte grid, so the frame ends in padding.
    assert_ne!(group.batches()[0].encoded().len() % 8, 0);
    let mut bad_record = valid.clone();
    let entry_end = group.batch_offsets()[0] as usize + group.batches()[0].encoded().len();
    bad_record[entry_end - 1] ^= 1;
    let mut bad_padding = valid.clone();
    *bad_padding.last_mut().unwrap() = 1;
    let mut trailing = valid.clone();
    trailing.extend_from_slice(&[0; 8]);
    for (bytes, error) in [
        (valid.clone(), None),
        (bad_record, Some(GroupError::Frame(FrameError::RecordCrc))),
        (bad_padding, Some(GroupError::Frame(FrameError::Malformed))),
        (trailing, Some(GroupError::TrailingBytes)),
    ] {
        match error {
            Some(error) => assert_eq!(decode(&shape(), bytes, bl, gl).unwrap_err(), error),
            None => assert_eq!(
                decode(&shape(), bytes, bl, gl).unwrap().batches()[0].encoded(),
                group.batches()[0].encoded()
            ),
        }
    }
    // The frame belongs to one log, epoch and offset.
    for (other_stream, offset) in [
        (stream(), OFFSET + 8),
        (
            Stream {
                epoch: 3,
                ..stream()
            },
            OFFSET,
        ),
        (
            Stream {
                database: [2; 16],
                ..stream()
            },
            OFFSET,
        ),
    ] {
        assert_eq!(
            CompleteGroup::decode(
                &shape(),
                &other_stream,
                offset,
                valid.clone().into(),
                bl,
                gl
            )
            .unwrap_err(),
            GroupError::Frame(FrameError::FrameCrc)
        );
    }
}

#[test]
fn immutable_groups_can_be_decoded_concurrently() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    let frame = Bytes::from(frame_of(&group));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..16 {
                    let decoded = decode(&shape(), frame.clone(), bl, gl).unwrap();
                    assert_eq!(decoded.batch_offsets(), group.batch_offsets());
                }
            });
        }
    });
}

#[test]
fn bytes_shorter_than_the_frame_header_are_truncated() {
    let (bl, gl) = limits();
    for length in [0, 1, FRAME_HEADER_LEN - 1] {
        assert_eq!(
            decode(&shape(), vec![0u8; length], bl, gl).unwrap_err(),
            GroupError::Frame(FrameError::Truncated)
        );
    }
    // A zero header declares no frame.
    assert_eq!(
        decode(&shape(), vec![0u8; FRAME_HEADER_LEN], bl, gl).unwrap_err(),
        GroupError::Frame(FrameError::Malformed)
    );
}

/// The batches of `frame` at `offsets`, each decoded from its own copy.
fn copied_member_decode(
    shape: &KeyShape,
    frame: &[u8],
    group: &CompleteGroup,
    bl: BatchLimits,
) -> Vec<CompleteBatch> {
    group
        .batch_offsets()
        .iter()
        .zip(group.batches())
        .map(|(offset, batch)| {
            let offset = *offset as usize;
            let encoded = frame[offset..offset + batch.encoded().len()].to_vec();
            CompleteBatch::decode(shape, &stream(), Bytes::from(encoded), bl)
                .expect("member decode")
        })
        .collect()
}

/// The zero-copy group decoder must return exactly what a copying decode of
/// each member returns, for every group shape, and each batch must be a slice
/// of the frame rather than a fresh allocation.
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
                    let version = BatchVersion {
                        epoch: 2,
                        sequence: index as u64,
                    };
                    CompleteBatch::new(
                        &shape,
                        BatchId::of_version([1; 16], version),
                        version,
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
            let context = format!("count={count} value_len={value_len}");
            let group = CompleteGroup::new(&shape, batches, bl, gl).unwrap();
            let frame = Bytes::from(frame_of(&group));
            let copied = copied_member_decode(&shape, &frame, &group, bl);
            assert!(
                frame
                    .range_of_slice(copied[0].encoded().as_ref())
                    .is_none(),
                "the copying oracle must not share the frame: {context}"
            );
            let owned = decode(&shape, frame.clone(), bl, gl).unwrap();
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
                    frame.range_of_slice(decoded.encoded().as_ref()).is_some(),
                    "batch payload must slice the frame, not copy: {context}"
                );
            }
            checked += 1;
        }
    }
    assert!(checked >= 32, "corpus too small: {checked} groups");
}

/// The owned decoder keeps every check the copying decoder had: a corrupted
/// byte must be rejected even when the caller already handed over the bytes.
#[test]
fn owned_decode_rejects_every_corrupted_frame_byte() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1), batch(4, 2)], bl, gl).unwrap();
    let frame = frame_of(&group);
    for index in 0..frame.len() {
        let mut bytes = frame.clone();
        bytes[index] ^= 0x80;
        assert!(
            decode(&shape(), bytes, bl, gl).is_err(),
            "byte {index} of the frame must be rejected"
        );
    }
}

/// The frame CRC does not cover entry bytes: only the record CRC can catch a
/// changed entry, on the zero-copy path too.
#[test]
fn owned_decode_checks_every_record_crc_behind_a_valid_frame_crc() {
    let (bl, gl) = limits();
    let group = CompleteGroup::new(&shape(), vec![batch(3, 1)], bl, gl).unwrap();
    let frame = frame_of(&group);
    let descriptors = group.batches()[0].record_descriptors().to_vec();
    for descriptor in descriptors {
        let mut bytes = frame.clone();
        let entry_end = group.batch_offsets()[0] as usize
            + descriptor.offset as usize
            + descriptor.len as usize;
        bytes[entry_end - 1] ^= 1;
        assert_eq!(
            decode(&shape(), bytes, bl, gl).unwrap_err(),
            GroupError::Frame(FrameError::RecordCrc)
        );
    }
}
