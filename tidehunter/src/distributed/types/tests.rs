use super::*;

impl ValueRecordReference {
    pub fn mutation_version(self) -> MutationVersion {
        MutationVersion {
            batch: self.batch_version,
            operation_index: self.descriptor.operation_index,
        }
    }
}

fn hex(value: &impl Serialize) -> String {
    bincode::serialize(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// These types travel between the coordinator and the owners, so their field
/// order and widths are the format. The wire codec is bincode with fixed-width
/// little-endian integers, as `bincode::serialize` writes them.
#[test]
fn golden_identity_and_location_types_keep_their_bytes() {
    let version = BatchVersion {
        epoch: 2,
        sequence: 3,
    };
    let version_hex = "02000000000000000300000000000000";
    assert_eq!(hex(&version), version_hex);

    // The operation of an id is its epoch and sequence, little endian.
    let id = BatchId::of_version([9; 16], version);
    let id_hex = format!("{}{version_hex}", "09".repeat(16));
    assert_eq!(hex(&id), id_hex);

    let mutation = MutationVersion {
        batch: version,
        operation_index: 4,
    };
    assert_eq!(hex(&mutation), format!("{version_hex}04000000"));
    assert_eq!(hex(&RequestAuthority { epoch: 5 }), "0500000000000000");

    let address = PhysicalValueAddress {
        partition: 6,
        segment_generation: 7,
        offset: 8,
        len: 9,
    };
    let address_hex = "060000000700000000000000080000000000000009000000";
    assert_eq!(hex(&address), address_hex);
    assert_eq!(
        hex(&OwnerPosition {
            batch: version,
            operation_index: 4,
            address,
        }),
        format!("{version_hex}04000000{address_hex}")
    );

    assert_eq!(hex(&RecordKind::Put), "00000000");
    let descriptor = RecordDescriptor {
        operation_index: 4,
        offset: 10,
        len: 11,
        keyspace: 12,
        kind: RecordKind::Delete,
        key_len: 13,
        value_offset: 14,
        value_len: 0,
    };
    let descriptor_hex = concat!(
        "04000000", "0a000000", "0b000000", "0c", "01000000", "0d000000", "0e000000", "00000000",
    );
    assert_eq!(hex(&descriptor), descriptor_hex);
    assert_eq!(
        hex(&ValueRecordReference {
            batch_id: id,
            batch_version: version,
            batch_address: address,
            descriptor,
        }),
        format!("{id_hex}{version_hex}{address_hex}{descriptor_hex}")
    );
}
