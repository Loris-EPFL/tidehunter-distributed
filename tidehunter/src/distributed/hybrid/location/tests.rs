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
