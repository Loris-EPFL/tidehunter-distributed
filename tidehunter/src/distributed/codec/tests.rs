//! Unit tests of the complete-batch codec.
use super::*;
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig, KeyType};

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn limits() -> BatchLimits {
    BatchLimits {
        max_operations: 32,
        max_encoded_bytes: 4096,
    }
}

fn identity() -> BatchId {
    BatchId::of_version([1; 16], version())
}

fn version() -> BatchVersion {
    BatchVersion {
        epoch: 7,
        sequence: 11,
    }
}

/// The log the batches of `version()` are decoded from.
fn stream() -> Stream {
    Stream {
        database: [1; 16],
        partition: 3,
        epoch: 7,
    }
}

fn put(value: &'static [u8]) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: b"key1"[..].into(),
        value: value.into(),
    }
}

fn batch(mutations: Vec<Mutation>) -> CompleteBatch {
    CompleteBatch::new(
        &shape(),
        identity().database,
        version(),
        mutations,
        limits(),
    )
    .unwrap()
}

/// Construction carries each entry's CRC in its record header; a decode checks
/// those against the entry bytes.
#[test]
fn carried_checksums_pass_a_full_rehash_at_every_length() {
    let limits = BatchLimits {
        max_operations: 16,
        max_encoded_bytes: 1 << 20,
    };
    for len in [0, 1, 500, 511, 512, 1023, 1024, 2047, 4095, 4096, 65_536] {
        let mutations: Vec<_> = (0..3u8)
            .map(|seed| Mutation::Put {
                keyspace: KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![seed.wrapping_add(len as u8); len].into(),
            })
            .collect();
        let built = CompleteBatch::new(&shape(), identity().database, version(), mutations, limits)
            .unwrap();
        let decoded = CompleteBatch::decode(&shape(), &stream(), built.encoded().clone(), limits)
            .expect("verifies");
        // Publication reads these and hashes nothing for a built batch.
        assert_eq!(
            built.headers().len(),
            built.record_descriptors().len(),
            "len {len}"
        );
        for (index, descriptor) in built.record_descriptors().iter().enumerate() {
            let entry = descriptor.offset as usize + 8
                ..descriptor.offset as usize + descriptor.len as usize;
            let crc = Some(crc32fast::hash(&built.encoded()[entry]));
            // Carried by construction and read back from the record by a decode.
            assert_eq!(
                built.member_payload_crc(descriptor),
                crc,
                "len {len} member {index}"
            );
            assert_eq!(
                decoded.member_payload_crc(descriptor),
                crc,
                "len {len} decoded member {index}"
            );
        }
    }
}

#[test]
fn validated_borrowed_layout_preserves_canonical_identity_and_untrusted_checks() {
    let mutations = vec![
        put(b"value"),
        Mutation::Delete {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
        },
    ];
    let validated = CompleteBatch::validated_mutations(&shape(), &mutations, limits()).unwrap();
    let prepared = validated.encode(identity().database, version()).unwrap();
    let ordinary = batch(mutations.clone());
    assert_eq!(prepared.encoded(), ordinary.encoded());
    assert_eq!(validated.encoded_len(), prepared.encoded().len());
    let mut corrupt = prepared.encoded().to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    assert!(CompleteBatch::decode(&shape(), &stream(), corrupt.into(), limits()).is_err());
    let invalid = [Mutation::Put {
        keyspace: KeySpace(0),
        key: b"short"[..].into(),
        value: b"v"[..].into(),
    }];
    assert!(CompleteBatch::validated_mutations(&shape(), &invalid, limits()).is_err());
}

/// Reseal the record CRCs that still fit, so that only the changed structure
/// is left to reject.
fn resealed(mut bytes: Vec<u8>) -> Bytes {
    let mut at = HEADER_LEN;
    while let Some(len) = bytes
        .get(at..at + 4)
        .map(|len| u32::from_be_bytes([len[0], len[1], len[2], len[3]]) as usize)
    {
        let entry =
            at + MEMBER_HEADER_LEN..at.saturating_add(MEMBER_HEADER_LEN).saturating_add(len);
        let Some(crc) = bytes.get(entry.clone()).map(crc32fast::hash) else {
            break;
        };
        bytes[at + 4..entry.start].copy_from_slice(&crc.to_be_bytes());
        at = entry.end;
    }
    bytes.into()
}

#[test]
fn construction_and_decode_drop_oversized_input_owners_without_changing_records() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Tracked {
        bytes: Vec<u8>,
        dropped: Arc<AtomicBool>,
    }
    impl AsRef<[u8]> for Tracked {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    impl minibytes::BytesOwner for Tracked {}
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let owner = Bytes::from_owner(Tracked {
        bytes: vec![b'x'; 16384],
        dropped: dropped.clone(),
    });
    let mut input = Vec::with_capacity(1024);
    input.push(Mutation::Put {
        keyspace: KeySpace(0),
        key: owner.slice(0..4),
        value: owner.slice(4..20),
    });
    input.push(Mutation::Delete {
        keyspace: KeySpace(0),
        key: owner.slice(0..4),
    });
    drop(owner);
    let canonical = batch(input);
    assert!(
        dropped.load(Ordering::SeqCst),
        "construction keeps no caller buffer"
    );
    let encoded = canonical.encoded().clone();
    assert_eq!(canonical.mutations.capacity(), canonical.mutations.len());
    let BatchDescriptors::Points(descriptors) = &canonical.descriptors else {
        panic!("point batch has point descriptors");
    };
    assert_eq!(descriptors.capacity(), descriptors.len());
    let decoded = CompleteBatch::decode(&shape(), &stream(), encoded.clone(), limits()).unwrap();
    assert_eq!(canonical.mutations(), decoded.mutations());
    assert_eq!(canonical.record_descriptors(), decoded.record_descriptors());

    // Visible owner length can be small while retained Vec capacity is huge.
    // External bytes always detach, even when into_owned would keep them.
    let dropped = Arc::new(AtomicBool::new(false));
    let mut backing = Vec::with_capacity(1024 * 1024);
    backing.extend_from_slice(&encoded);
    let input = Bytes::from_owner(Tracked {
        bytes: backing,
        dropped: dropped.clone(),
    });
    let decoded = CompleteBatch::decode(&shape(), &stream(), input, limits()).unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "decode keeps no input buffer"
    );
    assert_eq!(decoded.encoded(), canonical.encoded());
    assert_eq!(decoded.mutations(), canonical.mutations());
}

#[test]
fn owned_decode_reuses_exact_buffer_and_arbitrary_decode_detaches_mmap() {
    use std::io::{Seek, SeekFrom, Write};
    let original = batch(vec![put(b"owned value")]);
    let encoded = original.encoded().as_ref().to_vec();
    assert_eq!(encoded.len(), encoded.capacity());
    let pointer = encoded.as_ptr();
    let decoded = CompleteBatch::decode_owned(&shape(), &stream(), encoded, limits()).unwrap();
    assert_eq!(decoded.encoded().as_ptr(), pointer);
    assert_eq!(decoded.mutations(), original.mutations());
    let invalid = vec![0; limits().max_encoded_bytes + 1];
    assert!(matches!(
        CompleteBatch::decode_owned(&shape(), &stream(), invalid, limits()),
        Err(CodecError::TooLarge)
    ));

    let temp = tempdir::TempDir::new("codec-owned-decode").unwrap();
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(temp.path().join("input"))
        .unwrap();
    file.write_all(original.encoded()).unwrap();
    file.sync_all().unwrap();
    // SAFETY: the test keeps the file allocated at its original length and
    // uses only a same-length write after decode; no mapping is truncated.
    let map = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };
    let mapped = Bytes::from_owner(map);
    let decoded = CompleteBatch::decode(&shape(), &stream(), mapped.clone(), limits()).unwrap();
    // The tag of the entry: a byte that the record CRC covers.
    let entry = HEADER_LEN + MEMBER_HEADER_LEN;
    file.seek(SeekFrom::Start(entry as u64)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    assert_eq!(mapped[entry], b'X');
    assert_eq!(decoded.encoded(), original.encoded());
    assert_eq!(decoded.mutations(), original.mutations());
    assert!(CompleteBatch::decode(&shape(), &stream(), mapped, limits()).is_err());
}

/// The window of an accepted frame is decoded in place. Frame acceptance has
/// checked its record CRCs, so only the structure and the schema are checked
/// here; a copying decode checks the CRCs too.
#[test]
fn accepted_window_decode_slices_it_without_copying_and_keeps_the_shape_checks() {
    let original = batch(vec![
        put(b"shared value"),
        Mutation::Delete {
            keyspace: KeySpace(0),
            key: b"key2"[..].into(),
        },
    ]);
    let owner = Bytes::from(original.encoded().as_ref().to_vec());
    let window = owner.slice(..);
    let pointer = window.as_ptr();
    let decoded =
        CompleteBatch::from_accepted(&shape(), &stream(), window.clone(), limits()).unwrap();
    assert_eq!(
        decoded.encoded().as_ptr(),
        pointer,
        "the in-place decoder must keep the caller's window instead of copying it"
    );
    assert_eq!(decoded.mutations(), original.mutations());
    assert_eq!(decoded.headers(), original.headers());
    assert_ne!(
        CompleteBatch::decode(&shape(), &stream(), window.clone(), limits())
            .unwrap()
            .encoded()
            .as_ptr(),
        pointer,
        "the copying decoder must not share the caller's window"
    );
    for cut in 0..window.len() {
        assert!(
            CompleteBatch::from_accepted(&shape(), &stream(), window.slice(..cut), limits())
                .is_err(),
            "cut {cut}"
        );
    }
    let mut trailing = original.encoded().to_vec();
    trailing.push(0);
    assert_eq!(
        CompleteBatch::from_accepted(&shape(), &stream(), trailing.into(), limits()).unwrap_err(),
        CodecError::TrailingBytes
    );
    let wrong_shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    assert!(matches!(
        CompleteBatch::from_accepted(&wrong_shape, &stream(), window, limits()),
        Err(CodecError::InvalidKeyLength { .. })
    ));
    // Every byte of a record is checked by the copying decoder. The batch
    // header is covered by the frame around the batch.
    for index in HEADER_LEN..original.encoded().len() {
        let mut bytes = original.encoded().as_ref().to_vec();
        bytes[index] ^= 1;
        assert!(
            CompleteBatch::decode(&shape(), &stream(), Bytes::from(bytes), limits()).is_err(),
            "byte {index} must be rejected"
        );
    }
}

#[test]
fn invalid_native_routing_is_rejected_before_complete_authority_exists() {
    let original = batch(vec![put(b"value")]);
    let prefix_shape = KeyShape::new_single_config_indexing(
        KeyIndexing::VariableLength,
        1,
        KeyType::prefix_uniform(8, 0),
        KeySpaceConfig::new(),
    );
    for target in [
        prefix_shape,
        KeyShape::new_single_config_indexing(
            KeyIndexing::Reduction(4, 1..8),
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new(),
        ),
        KeyShape::new_single_config_indexing(
            KeyIndexing::Reduction(4, std::ops::Range { start: 3, end: 2 }),
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new(),
        ),
    ] {
        let expected = CodecError::InvalidRouting { keyspace: 0 };
        assert_eq!(
            CompleteBatch::new(
                &target,
                identity().database,
                version(),
                original.mutations().to_vec(),
                limits()
            )
            .unwrap_err(),
            expected
        );
        assert_eq!(
            CompleteBatch::decode(&target, &stream(), original.encoded().clone(), limits())
                .unwrap_err(),
            expected
        );
        assert_eq!(
            original.validate_for(&target, limits()).unwrap_err(),
            expected
        );
    }

    // Prefix routing uses the reduced hash length, not the original key's
    // length. Preserve native support for a short/empty key under hashing.
    let hashed = KeyShape::new_single_config_indexing(
        KeyIndexing::Hash,
        1,
        KeyType::prefix_uniform(8, 0),
        KeySpaceConfig::new(),
    );
    let empty_key = Mutation::Put {
        keyspace: KeySpace(0),
        key: Vec::<u8>::new().into(),
        value: b"value"[..].into(),
    };
    assert!(
        CompleteBatch::new(
            &hashed,
            identity().database,
            version(),
            vec![empty_key],
            limits()
        )
        .is_ok()
    );
}

#[test]
fn uniform_cell_arithmetic_is_checked_before_authority() {
    let original = batch(vec![put(b"value")]);
    let overflow = KeyShape::new_single(4, 2, KeyType::uniform(1usize << (usize::BITS - 1)));
    // This largest power-of-two cell count representable in u32 remains a
    // valid routing configuration. No cell table is allocated by this test.
    let boundary = KeyShape::new_single(4, 1, KeyType::uniform(1usize << 31));
    let accepted = CompleteBatch::new(
        &boundary,
        identity().database,
        version(),
        original.mutations().to_vec(),
        limits(),
    )
    .unwrap();
    let _ = boundary
        .ks(KeySpace(0))
        .cell_id(accepted.mutations()[0].point_key().unwrap());

    // Deserialization can encounter a zero count even though the ordinary
    // KeyType constructor rejects it. It must fail the same admission gate.
    let zero_yaml = shape()
        .to_yaml()
        .unwrap()
        .replace("cells_per_mutex: 1", "cells_per_mutex: 0");
    let zero = KeyShape::from_yaml(&zero_yaml).unwrap();
    let mut invalid_shapes = vec![overflow, zero];
    #[cfg(target_pointer_width = "64")]
    invalid_shapes.push(KeyShape::new_single(4, 1, KeyType::uniform(1usize << 32)));
    for target in invalid_shapes {
        let expected = CodecError::InvalidRouting { keyspace: 0 };
        assert_eq!(
            CompleteBatch::new(
                &target,
                identity().database,
                version(),
                original.mutations().to_vec(),
                limits(),
            )
            .unwrap_err(),
            expected
        );
        assert_eq!(
            CompleteBatch::decode(&target, &stream(), original.encoded().clone(), limits())
                .unwrap_err(),
            expected
        );
        assert_eq!(
            original.validate_for(&target, limits()).unwrap_err(),
            expected
        );
    }
}

#[test]
fn encoded_batch_roundtrip_preserves_native_records_and_duplicate_key_order() {
    let original = batch(vec![
        put(b"first"),
        Mutation::Delete {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
        },
        put(b"last"),
    ]);
    let decoded =
        CompleteBatch::decode(&shape(), &stream(), original.encoded().clone(), limits()).unwrap();
    assert_eq!(original.mutations(), decoded.mutations());
    assert_eq!(original.encoded(), decoded.encoded());
    assert_eq!(decoded.id(), original.id());
    assert_eq!(decoded.version(), original.version());
    assert!(decoded.mutation_version(0) < decoded.mutation_version(2));
    assert_eq!(decoded.mutation_version(3), None);
    // The envelope retains native record/tombstone bytes, rather than a
    // second serialization with subtly different key/value behavior.
    let mut cursor = Cursor::new(&original.encoded()[HEADER_LEN..]);
    for mutation in original.mutations() {
        let len = cursor.u32().unwrap() as usize;
        cursor.take(4).unwrap();
        let native = WalEntry::from_bytes(cursor.take(len).unwrap().to_vec().into());
        match (native, mutation) {
            (
                WalEntry::Record(ks, key, value, false),
                Mutation::Put {
                    keyspace,
                    key: k,
                    value: v,
                },
            ) => {
                assert_eq!((ks, key, value), (*keyspace, k.clone(), v.clone()));
            }
            (WalEntry::Remove(ks, key), Mutation::Delete { keyspace, key: k }) => {
                assert_eq!((ks, key), (*keyspace, k.clone()));
            }
            other => panic!("unexpected native record: {other:?}"),
        }
    }
}

#[test]
fn malformed_or_oversized_input_never_reaches_native_trusted_parser() {
    let original = batch(vec![put(b"some value")]);
    let decode = |bytes: Bytes| CompleteBatch::decode(&shape(), &stream(), bytes, limits());
    for len in 0..original.encoded().len() {
        assert!(decode(original.encoded().slice(..len)).is_err());
    }
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode(resealed(bytes)),
        Err(CodecError::Truncated)
    ));
    // The last four header bytes hold the kind (2 bits) and the count.
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN - 4..HEADER_LEN].copy_from_slice(&((1u32 << 30) - 1).to_be_bytes());
    assert!(matches!(
        decode(bytes.into()),
        Err(CodecError::InvalidOperationCount)
    ));
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN - 4..HEADER_LEN].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode(bytes.into()),
        Err(CodecError::InvalidFormat)
    ));
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN + MEMBER_HEADER_LEN] = 5; // No user relocation entry.
    assert!(matches!(
        decode(resealed(bytes)),
        Err(CodecError::InvalidMutation)
    ));
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN + MEMBER_HEADER_LEN + 2..HEADER_LEN + MEMBER_HEADER_LEN + 4]
        .copy_from_slice(&u16::MAX.to_be_bytes());
    assert!(matches!(
        decode(resealed(bytes)),
        Err(CodecError::Truncated)
    ));
    let mut bytes = original.encoded().to_vec();
    bytes.push(0);
    assert!(matches!(
        decode(resealed(bytes)),
        Err(CodecError::TrailingBytes)
    ));
}

#[test]
fn semantics_are_validated_even_when_every_crc_is_valid() {
    let original = batch(vec![put(b"value")]);
    let mut bytes = original.encoded().to_vec();
    bytes[HEADER_LEN + MEMBER_HEADER_LEN + 1] = 255;
    assert!(matches!(
        CompleteBatch::decode(&shape(), &stream(), resealed(bytes), limits()),
        Err(CodecError::UnknownKeySpace(255))
    ));
    let incompatible_shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    assert!(matches!(
        CompleteBatch::decode(
            &incompatible_shape,
            &stream(),
            original.encoded().clone(),
            limits()
        ),
        Err(CodecError::InvalidKeyLength { .. })
    ));
    let destroyed_shape = shape();
    destroyed_shape.iter_ks().next().unwrap().mark_destroyed();
    assert!(matches!(
        CompleteBatch::decode(
            &destroyed_shape,
            &stream(),
            original.encoded().clone(),
            limits()
        ),
        Err(CodecError::DestroyedKeySpace(0))
    ));
}

#[test]
fn variable_keys_and_empty_values_preserve_native_semantics() {
    let variable_shape = KeyShape::new_single_config_indexing(
        KeyIndexing::VariableLength,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default(),
    );
    let mutations = vec![Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::new(),
        value: Bytes::new(),
    }];
    let batch = CompleteBatch::new(
        &variable_shape,
        identity().database,
        version(),
        mutations.clone(),
        limits(),
    )
    .unwrap();
    assert_eq!(
        CompleteBatch::decode(
            &variable_shape,
            &stream(),
            batch.encoded().clone(),
            limits()
        )
        .unwrap()
        .mutations(),
        &mutations
    );
}

#[test]
fn limits_reject_before_encoded_record_can_exist() {
    assert!(matches!(
        CompleteBatch::new(&shape(), identity().database, version(), vec![], limits()),
        Err(CodecError::InvalidOperationCount)
    ));
    let mut limit = limits();
    limit.max_operations = 1;
    assert!(matches!(
        CompleteBatch::new(
            &shape(),
            identity().database,
            version(),
            vec![put(b"a"), put(b"b")],
            limit
        ),
        Err(CodecError::InvalidOperationCount)
    ));
    limit = limits();
    limit.max_encoded_bytes = HEADER_LEN + MIN_MEMBER_LEN;
    assert!(matches!(
        CompleteBatch::new(
            &shape(),
            identity().database,
            version(),
            vec![put(b"a")],
            limit
        ),
        Err(CodecError::TooLarge)
    ));
    let invalid = Mutation::Put {
        keyspace: KeySpace(0),
        key: b"wrong length"[..].into(),
        value: Bytes::new(),
    };
    assert!(matches!(
        CompleteBatch::new(
            &shape(),
            identity().database,
            version(),
            vec![invalid],
            limits()
        ),
        Err(CodecError::InvalidKeyLength { .. })
    ));
}

fn address(batch: &CompleteBatch) -> PhysicalValueAddress {
    PhysicalValueAddress {
        partition: 3,
        segment_generation: 5,
        offset: 1024,
        len: batch.encoded().len() as u32,
    }
}

fn member_bytes(batch: &CompleteBatch, descriptor: RecordDescriptor) -> Bytes {
    batch
        .encoded()
        .slice(descriptor.offset as usize..(descriptor.offset + descriptor.len) as usize)
}

#[test]
fn scalar_reads_verify_only_one_member_and_keep_zero_copy_values() {
    let large = Mutation::Put {
        keyspace: KeySpace(0),
        key: b"key2"[..].into(),
        value: vec![42; 1024 * 1024].into(),
    };
    let original = CompleteBatch::new(
        &shape(),
        identity().database,
        version(),
        vec![large, put(b"tiny")],
        BatchLimits {
            max_operations: 32,
            max_encoded_bytes: 2 * 1024 * 1024,
        },
    )
    .unwrap();
    let reference = original.record_reference(address(&original), 1).unwrap();
    let member = member_bytes(&original, reference.descriptor);
    assert_eq!(member.len(), MEMBER_HEADER_LEN + 4 + 4 + 4);
    assert!(original.encoded().len() > 1024 * 1024);
    let Mutation::Put { value, .. } =
        CompleteBatch::decode_record(&shape(), &reference, member.clone()).unwrap()
    else {
        panic!("expected put");
    };
    assert_eq!(&value[..], b"tiny");
    assert_eq!(
        value.as_ptr(),
        member[reference.descriptor.value_offset as usize..].as_ptr()
    );
    assert_eq!(
        reference.mutation_version(),
        original.mutation_version(1).unwrap()
    );
    // Corrupt a sibling after the container was validated. A point read is
    // independent; later whole-batch recovery must still reject corruption.
    let mut corrupt = original.encoded().to_vec();
    corrupt[original.record_descriptors()[0].offset as usize + MEMBER_HEADER_LEN + 8] ^= 1;
    let corrupt: Bytes = corrupt.into();
    assert!(
        CompleteBatch::decode(
            &shape(),
            &stream(),
            corrupt.clone(),
            BatchLimits {
                max_operations: 32,
                max_encoded_bytes: 2 * 1024 * 1024,
            }
        )
        .is_err()
    );
    let descriptor = reference.descriptor;
    assert!(
        CompleteBatch::decode_record(
            &shape(),
            &reference,
            corrupt
                .slice(descriptor.offset as usize..(descriptor.offset + descriptor.len) as usize,)
        )
        .is_ok()
    );
}

#[test]
fn grouped_record_verification_preserves_order_ownership_and_every_member_check() {
    let bounds = BatchLimits {
        max_operations: 32,
        max_encoded_bytes: 512 * 1024,
    };
    let mut records = Vec::new();
    for sequence in 1..=2 {
        let mutations = (0..17)
            .map(|i| {
                let key = (i as u32).to_be_bytes().to_vec().into();
                if i % 7 == 0 {
                    Mutation::Delete {
                        keyspace: KeySpace(0),
                        key,
                    }
                } else {
                    Mutation::Put {
                        keyspace: KeySpace(0),
                        key,
                        value: vec![
                            (sequence * 17 + i) as u8;
                            [0, 1, 127, 128, 129, 1024, 8192][i % 7]
                        ]
                        .into(),
                    }
                }
            })
            .collect();
        let version = BatchVersion {
            epoch: 3,
            sequence: sequence as u64,
        };
        let batch = CompleteBatch::new(&shape(), [1; 16], version, mutations, bounds).unwrap();
        for operation in (0..17).rev() {
            let reference = batch.record_reference(address(&batch), operation).unwrap();
            records.push((reference, member_bytes(&batch, reference.descriptor)));
        }
    }
    records.push(records[0].clone());
    let scalar: Vec<_> = records
        .iter()
        .map(|(reference, bytes)| {
            CompleteBatch::decode_record(&shape(), reference, bytes.clone()).unwrap()
        })
        .collect();
    let grouped = CompleteBatch::decode_records(&shape(), &records).unwrap();
    assert_eq!(grouped, scalar);
    assert!(
        CompleteBatch::decode_records(&shape(), &[])
            .unwrap()
            .is_empty()
    );
    for (mutation, (reference, bytes)) in grouped.iter().zip(&records) {
        if let Mutation::Put { value, .. } = mutation {
            assert_eq!(
                value.as_ptr(),
                bytes[reference.descriptor.value_offset as usize..].as_ptr()
            );
        }
    }
    // No partial Vec may escape when a later member fails.
    for bad in 0..records.len() {
        let mut input = records.clone();
        let mut bytes = input[bad].1.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        input[bad].1 = bytes.into();
        assert!(CompleteBatch::decode_records(&shape(), &input).is_err());
        input[bad] = records[bad].clone();
        input[bad].1 = input[bad].1.slice(..input[bad].1.len() - 1);
        assert!(CompleteBatch::decode_records(&shape(), &input).is_err());
    }
    let wrong_shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    assert!(CompleteBatch::decode_records(&wrong_shape, &records).is_err());
}

#[test]
fn scalar_reference_rejects_corruption_truncation_wrong_member_and_forged_metadata() {
    let original = batch(vec![put(b"same"), put(b"same")]);
    let reference = original.record_reference(address(&original), 0).unwrap();
    let member = member_bytes(&original, reference.descriptor);
    for end in 0..member.len() {
        assert!(CompleteBatch::decode_record(&shape(), &reference, member.slice(..end)).is_err());
    }
    let mut corrupt = member.to_vec();
    corrupt[MEMBER_HEADER_LEN] ^= 1;
    assert_eq!(
        CompleteBatch::decode_record(&shape(), &reference, corrupt.into()).unwrap_err(),
        CodecError::ChecksumMismatch
    );
    for byte in 0..member.len() {
        let mut corrupt = member.to_vec();
        corrupt[byte] ^= 1;
        assert!(CompleteBatch::decode_record(&shape(), &reference, corrupt.into()).is_err());
    }
    let mut forgeries = Vec::new();
    let mut forged = reference;
    forged.descriptor.offset = u32::MAX;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.len = u32::MAX;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.keyspace = 1;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.kind = RecordKind::Delete;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.key_len += 1;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.value_offset += 1;
    forgeries.push(forged);
    let mut forged = reference;
    forged.descriptor.value_len += 1;
    forgeries.push(forged);
    let mut forged = reference;
    forged.batch_address.len = 1;
    forgeries.push(forged);
    let mut forged = reference;
    forged.batch_address.offset = u64::MAX;
    forgeries.push(forged);
    for forged in forgeries {
        assert!(
            CompleteBatch::decode_record(&shape(), &forged, member.clone()).is_err(),
            "accepted {forged:?}"
        );
    }
    // The batch identity and version, the member's place, partition and
    // generation are checked by storage membership lookup, not by this content
    // parser.
    let mut moved = reference;
    moved.batch_address.partition += 1;
    moved.batch_address.segment_generation += 1;
    assert!(CompleteBatch::decode_record(&shape(), &moved, member).is_ok());
}

#[test]
fn mixed_keyspaces_and_repeated_mutations_keep_canonical_membership() {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("one", 4, 1, KeyType::uniform(1));
    builder.add_key_space_config_indexing(
        "two",
        KeyIndexing::VariableLength,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default(),
    );
    let shape = builder.build();
    let mutations = vec![
        put(b"first"),
        Mutation::Put {
            keyspace: KeySpace(1),
            key: Bytes::new(),
            value: Bytes::new(),
        },
        Mutation::Delete {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
        },
        put(b"last"),
    ];
    let original = CompleteBatch::new(
        &shape,
        identity().database,
        version(),
        mutations.clone(),
        limits(),
    )
    .unwrap();
    let decoded =
        CompleteBatch::decode(&shape, &stream(), original.encoded().clone(), limits()).unwrap();
    assert_eq!(original.record_descriptors(), decoded.record_descriptors());
    for (i, mutation) in mutations.into_iter().enumerate() {
        let reference = decoded.record_reference(address(&decoded), i).unwrap();
        assert_eq!(
            CompleteBatch::decode_record(
                &shape,
                &reference,
                member_bytes(&decoded, reference.descriptor)
            )
            .unwrap(),
            mutation
        );
    }
    assert!(original.record_reference(address(&original), 4).is_err());
    let mut wrong_address = address(&original);
    wrong_address.len += 8;
    assert!(original.record_reference(wrong_address, 0).is_err());
}
