//! Location-table allocation, bounds and resolution contract.

use super::{
    LocationTable, LocationTableBuilder, MAX_LOCATION_ID, MAX_LOCATIONS, MAX_OFFSET, StreamLocation,
};

mod access;

fn stored(entries: &[(u32, u64)]) -> Vec<StreamLocation> {
    entries
        .iter()
        .map(|&(partition, generation)| StreamLocation {
            partition,
            generation,
        })
        .collect()
}

#[test]
fn allocation_is_append_only_and_never_reuses_an_id() {
    let mut builder = LocationTableBuilder::new(stored(&[(0, 1), (1, 1)])).expect("builder");
    assert_eq!(builder.allocate(0, 1).expect("existing"), 0);
    assert_eq!(builder.allocate(1, 1).expect("existing"), 1);
    assert_eq!(builder.allocate(0, 2).expect("new"), 2);
    assert_eq!(builder.allocate(1, 2).expect("new"), 3);
    let table = builder.freeze(&[0, 1]).expect("freeze");
    assert_eq!(table.len(), 4);
    assert_eq!(table.location_id(0, 2), Some(2));
    assert_eq!(table.location_id(1, 2), Some(3));
    assert_eq!(table.resolve(2).map(|entry| entry.generation), Some(2));
    assert_eq!(table.owner_slot(3), Some(1));
    assert_eq!(table.stored(), stored(&[(0, 1), (1, 1), (0, 2), (1, 2)]));
}

#[test]
fn allocation_fails_closed_at_the_19_bit_bound() {
    let mut builder = LocationTableBuilder::new(Vec::new()).expect("builder");
    for id in 0..MAX_LOCATIONS {
        let partition = u32::try_from(id % 1024).expect("partition");
        let generation = u64::try_from(id / 1024).expect("generation");
        assert_eq!(
            builder.allocate(partition, generation).expect("allocate"),
            u32::try_from(id).expect("id")
        );
    }
    let error = builder
        .allocate(1024, 0)
        .expect_err("the 19-bit table must refuse a new stream");
    assert!(error.to_string().contains("exhausted"), "{error}");
    assert_eq!(MAX_LOCATION_ID, (MAX_LOCATIONS - 1) as u32);
    assert_eq!(MAX_OFFSET, (1u64 << 45) - 1);
}

#[test]
fn a_duplicate_stream_in_the_stored_table_is_refused() {
    let error = LocationTableBuilder::new(stored(&[(0, 1), (0, 1)]))
        .expect_err("duplicate stream must fail closed");
    assert!(error.to_string().contains("more than once"), "{error}");
}

#[test]
fn a_stored_row_naming_an_unconfigured_partition_is_refused() {
    let error = LocationTable::from_stored(&stored(&[(0, 1), (9, 1)]), &[0, 1])
        .expect_err("unconfigured partition must fail closed");
    assert!(error.to_string().contains("partition 9"), "{error}");
}

#[test]
fn an_over_bound_stored_table_is_refused() {
    let mut entries = Vec::with_capacity(MAX_LOCATIONS + 1);
    for id in 0..=MAX_LOCATIONS {
        entries.push(StreamLocation {
            partition: u32::try_from(id % 1024).expect("partition"),
            generation: u64::try_from(id / 1024).expect("generation"),
        });
    }
    let error = LocationTableBuilder::new(entries).expect_err("over-bound table must fail closed");
    assert!(error.to_string().contains("19-bit bound"), "{error}");
}
