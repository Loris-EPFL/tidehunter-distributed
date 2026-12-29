use super::*;

#[test]
#[should_panic(expected = "compressed_batch_cache_bytes must be non-zero")]
fn validate_rejects_zero_cache_budget() {
    let mut config = Config::small();
    config.batch_codec = Some(BatchCodec::Lz4);
    config.compressed_batch_cache_bytes = Some(0);
    config.validate();
}

#[test]
#[should_panic(expected = "wal_generations must be at least 1")]
fn validate_rejects_zero_wal_generations() {
    let mut config = Config::small();
    config.wal_generations = 0;
    config.validate();
}

#[test]
#[should_panic(expected = "compressed_batch_cache_bytes requires batch_codec")]
fn validate_rejects_cache_without_codec() {
    let mut config = Config::small();
    config.compressed_batch_cache_bytes = Some(1024);
    config.validate();
}

#[test]
#[should_panic(expected = "index_blob_cache_bytes must be non-zero")]
fn validate_rejects_zero_index_blob_cache_budget() {
    let mut config = Config::small();
    config.index_blob_cache_bytes = Some(0);
    config.validate();
}

#[test]
#[should_panic(
    expected = "index_blob_cache_min_bytes 1024 exceeds index_blob_cache_bytes 1023"
)]
fn validate_rejects_index_blob_floor_above_budget() {
    let mut config = Config::small();
    config.index_blob_cache_bytes = Some(1023);
    config.index_blob_cache_min_bytes = 1024;
    config.validate();
}

#[test]
fn validate_accepts_index_blob_cache_with_default_floor() {
    let mut config = Config::small();
    config.index_blob_cache_bytes = Some(default_index_blob_cache_min_bytes());
    config.validate();
}

#[test]
fn auto_shard_threshold_defaults_to_half_a_fragment() {
    let mut config = Config::small();
    let half = (config.frag_size / 2) as usize;
    assert_eq!(config.auto_shard_threshold(), half);
    config.with_index_auto_shard_threshold(4096);
    assert_eq!(config.auto_shard_threshold(), 4096);
    config.with_index_auto_sharding();
    assert_eq!(config.auto_shard_threshold(), half);
    config.disable_index_auto_sharding();
    assert_eq!(config.auto_shard_threshold(), usize::MAX);
    config.validate();
}

#[test]
#[should_panic(expected = "exceeds the WAL fragment ceiling")]
fn validate_rejects_auto_shard_threshold_above_fragment() {
    let mut config = Config::small();
    config.with_index_auto_shard_threshold(config.frag_size as usize);
}

#[test]
#[should_panic(expected = "must be positive")]
fn validate_rejects_zero_auto_shard_threshold() {
    let mut config = Config::small();
    config.with_index_auto_shard_threshold(0);
}

fn bits_for(n: u8) -> u8 {
    let mut c = Config::small();
    c.wal_generations = n;
    c.generation_bits()
}

#[test]
fn test_wal_layout_label_defaults_to_kind_name() {
    let config = Config::small();
    assert_eq!(config.wal_layout(WalKind::Replay).label, "wal");
    assert_eq!(config.wal_layout(WalKind::Index).label, "index");
}

#[test]
fn test_generation_bits_table() {
    // (wal_generations, expected_bits) — bits encode the non-G0 generation id
    // and only need to disambiguate among `wal_generations - 1` values.
    let cases = [
        (1u8, 0u8), // no non-G0 generations
        (2, 0),     // 1 non-G0 gen, no bits needed
        (3, 1),     // 2 non-G0 gens -> 1 bit
        (4, 2),     // 3 non-G0 gens -> 2 bits
        (5, 2),     // 4 non-G0 gens -> 2 bits
        (6, 3),
        (8, 3), // 7 non-G0 gens -> 3 bits
        (9, 3), // 8 non-G0 gens -> 3 bits
        (10, 4),
        (17, 4), // 16 non-G0 gens -> 4 bits
        (18, 5),
    ];
    for (n, expected) in cases {
        assert_eq!(bits_for(n), expected, "wal_generations = {n}");
    }
}

#[test]
fn test_generation_bits_fit_encoding() {
    // For each supported N, the bit count must be enough to represent every
    // non-G0 generation id (1..=N-1).
    for n in 1u8..=32 {
        let bits = bits_for(n);
        let non_g0 = (n as u32).saturating_sub(1);
        if non_g0 <= 1 {
            assert_eq!(bits, 0);
        } else {
            let capacity = 1u32 << bits;
            assert!(
                capacity >= non_g0,
                "bits={bits} can encode {capacity} values, need {non_g0} for N={n}",
            );
            // And it must be the *minimum* such bit count.
            if bits > 0 {
                let smaller = 1u32 << (bits - 1);
                assert!(smaller < non_g0, "bits={bits} is not minimal for N={n}",);
            }
        }
    }
}

#[test]
#[should_panic(expected = "side_wal_min_occupancy_pct must be at most 50, given 51")]
fn test_side_wal_min_occupancy_pct_above_50_panics() {
    let mut c = Config::small();
    c.side_wal_min_occupancy_pct = 51;
    c.validate();
}

#[test]
#[should_panic(expected = "wal_generations must be >= 1")]
fn test_generation_bits_zero_panics() {
    let mut c = Config::small();
    c.wal_generations = 0;
    let _: u8 = c.generation_bits();
}
