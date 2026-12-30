//! Native configuration mapping.

use super::HybridIndexConfig;
use crate::compressed_batch::BatchCodec;
use crate::config::Config;
use crate::context::ReadType;
use crate::metrics::Metrics;
use crate::wal::position::{WalFileId, WalPosition};
use crate::wal::{PreparedWalWrite, Wal, WalWriter};
use std::time::Duration;

impl HybridIndexConfig {
    /// The exact native `Config::default()` index rows, not Sui's production
    /// values ([`Default`]). Tests use it for the native single-node geometry.
    pub(crate) fn native_default() -> Self {
        Self::from_native(&Config::default())
    }

    /// [`Default`] with 16 MiB index fragments, for tests that open a store.
    /// The mapper pre-faults whole fragments before it looks at a close
    /// request; with the production 1 GiB a test that closes soon after its
    /// open waits for that, past the join limit on a loaded host.
    pub(crate) fn for_tests() -> Self {
        Self {
            frag_size: 16 * 1024 * 1024,
            ..Self::default()
        }
    }
}

#[test]
fn defaults_are_suis_production_values_but_the_index_window() {
    let config = HybridIndexConfig::default();
    assert_eq!(config.frag_size, 1024 * 1024 * 1024);
    assert_eq!(config.max_maps, 8);
    assert_eq!(config.max_index_maps, Some(1024));
    assert_eq!(config.max_dirty_keys, 1024);
    assert_eq!(config.snapshot_written_bytes, 8 * 1024 * 1024 * 1024);
    assert_eq!(
        config.snapshot_unload_threshold,
        15 * 1024 * 1024 * 1024 / 2
    );
    assert_eq!(config.unload_jitter_pct, 30);
    assert_eq!(config.num_flusher_threads, 4);
    assert_eq!(config.wal_file_size, 10 * 1024 * 1024 * 1024);
    assert_eq!(config.relocation_max_reclaim_pct, 5);
    assert_eq!(config.relocation_stripe_bytes, 64 * 1024 * 1024 * 1024);
    assert_eq!(config.index_min_occupancy_pct, 15);
    assert_eq!(config.open_lock_retry_timeout, Duration::from_secs(5));
    assert!(!config.direct_io);
    assert!(!config.sync_flush);
    assert!(config.metrics_enabled);
    assert!(!config.batch_compression_requested());
}

/// With the default window a lookup reads every live index fragment through
/// its mapping: while the writer advances, after a reopen and after further
/// writes. A deleted file loses its maps.
#[test]
fn the_default_index_window_keeps_live_fragments_mapped() {
    // Four frames of 1,000 bytes fill a fragment, four fragments a file.
    const FRAGMENT: u64 = 4096;
    let layout = HybridIndexConfig {
        frag_size: FRAGMENT,
        wal_file_size: 4 * FRAGMENT,
        ..HybridIndexConfig::default()
    }
    .index_wal_layout();
    let dir = tempdir::TempDir::new("hybrid-index-maps").unwrap();
    let write = |writer: &WalWriter, frames: usize| -> Vec<WalPosition> {
        let positions = (0..frames)
            .map(|_| {
                writer
                    .write(&PreparedWalWrite::new(&vec![7u8; 1000]))
                    .unwrap()
                    .into_wal_position()
            })
            .collect();
        // The mapper has handled every finalized fragment before the reads.
        writer.wal_tracker_barrier();
        writer.gc(0).unwrap();
        positions
    };
    let assert_mapped = |wal: &Wal, positions: &[WalPosition], when: &str| {
        for &position in positions {
            let read = wal.random_reader_at(position, 0).unwrap().read_type();
            assert_eq!(
                read,
                ReadType::Mapped,
                "{when}: fragment {}",
                position.offset() / FRAGMENT
            );
        }
    };

    // The oldest file holds the first 16 live positions, in four fragments.
    let delete_oldest = |wal: &Wal, writer: &WalWriter, live: &mut Vec<WalPosition>, file| {
        let mapped = wal.mapped_fragments();
        writer
            .delete_files(vec![WalFileId::from_u64(file)])
            .unwrap();
        assert_eq!(wal.mapped_fragments(), mapped - 4, "maps of file {file}");
        assert!(live.drain(..16).all(|position| !wal.is_reachable(position)));
        assert_mapped(wal, live, "after a file is deleted");
    };

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal.writer_after(None).unwrap();
    let mut live = write(&writer, 48);
    assert_mapped(&wal, &live, "while the writer advances");
    // The writer's own finalized fragments.
    delete_oldest(&wal, &writer, &mut live, 0);
    drop(writer);
    drop(wal);

    let wal = Wal::open(dir.path(), layout.clone(), Metrics::new()).unwrap();
    let writer = wal
        .writer_after_premapped(live.last().copied(), live.iter().copied())
        .unwrap();
    assert_mapped(&wal, &live, "after a reopen");
    live.extend(write(&writer, 32));
    assert_mapped(&wal, &live, "after further writes");
    // Fragments mapped at the open.
    delete_oldest(&wal, &writer, &mut live, 1);
}

/// The distributed index mappings carry the random-read advice and whole
/// frames are copied with `pread`; the single-node layout of the same
/// configuration does neither.
#[cfg(target_os = "linux")]
#[test]
fn only_the_distributed_index_mappings_are_advised_random() {
    let config = HybridIndexConfig {
        frag_size: 4096,
        wal_file_size: 4 * 4096,
        ..HybridIndexConfig::default()
    };
    for (random, whole_frame) in [(true, ReadType::Syscall), (false, ReadType::Mapped)] {
        let dir = tempdir::TempDir::new("hybrid-index-advice").unwrap();
        let layout = config.index_wal_layout();
        let wal = if random {
            Wal::open_coordinator_index(dir.path(), layout, Metrics::new(), Default::default())
        } else {
            Wal::open(dir.path(), layout, Metrics::new())
        }
        .unwrap();
        let writer = wal.writer_after(None).unwrap();
        let position = writer
            .write(&PreparedWalWrite::new(&vec![7u8; 1000]))
            .unwrap()
            .into_wal_position();
        assert_eq!(wal.read(position).unwrap().0, whole_frame);
        assert_eq!(
            wal.random_reader_at(position, 0).unwrap().read_type(),
            ReadType::Mapped,
            "lookups read the mapping either way"
        );
        // `rr` in `VmFlags` is the kernel's random-read advice. Only the mapping
        // of the first fragment, which holds the record, is checked: the mapper
        // thread may still be advising the next fragment's.
        let name = dir.path().file_name().unwrap().to_str().unwrap();
        let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
        let flags: Vec<&str> = smaps
            .split_inclusive('\n')
            .skip_while(|line| {
                !(line.contains(name) && line.split_whitespace().nth(2) == Some("00000000"))
            })
            .find(|line| line.starts_with("VmFlags:"))
            .into_iter()
            .collect();
        let [flags] = flags[..] else {
            panic!("no mapping of the index WAL in smaps");
        };
        assert_eq!(
            flags.split_whitespace().any(|flag| flag == "rr"),
            random,
            "{flags}"
        );
    }
}

#[test]
fn to_native_config_carries_every_index_field() {
    let hybrid = HybridIndexConfig {
        frag_size: 32 * 1024 * 1024,
        max_dirty_keys: 64,
        num_flusher_threads: 2,
        commit_pool_size: 3,
        index_auto_shard_threshold: Some(1024),
        snapshot_unload_threshold: 42,
        ..HybridIndexConfig::default()
    };

    let native = hybrid.to_native_config();
    assert_eq!(native.frag_size, 32 * 1024 * 1024);
    assert_eq!(native.max_dirty_keys, 64);
    assert_eq!(native.num_flusher_threads, 2);
    assert_eq!(native.index_auto_shard_threshold, Some(1024));
    assert_eq!(native.snapshot_unload_threshold, 42);
    assert_eq!(
        native.commit_pool_size, 3,
        "the hybrid commit pool size maps to the native batch-commit pool"
    );
    assert!(native.batch_codec.is_none());
    assert!(native.compressed_batch_cache_bytes.is_none());
}

#[test]
fn from_native_preserves_index_fields_and_reports_compression() {
    let mut native = Config::small();
    native.batch_codec = Some(BatchCodec::Lz4);
    native.compressed_batch_cache_bytes = Some(1024);
    native.num_flusher_threads = 3;
    native.relocation_max_reclaim_pct = 17;
    native.relocation_stripe_bytes = 8 * 1024 * 1024;

    let hybrid = HybridIndexConfig::from_native(&native);
    assert_eq!(hybrid.frag_size, native.frag_size);
    assert_eq!(hybrid.max_dirty_keys, native.max_dirty_keys);
    assert_eq!(hybrid.num_flusher_threads, 3);
    assert_eq!(hybrid.wal_file_size, native.wal_file_size);
    assert_eq!(hybrid.relocation_max_reclaim_pct, 17);
    assert_eq!(hybrid.relocation_stripe_bytes, 8 * 1024 * 1024);
    assert_eq!(
        hybrid.to_native_config().relocation_stripe_bytes,
        8 * 1024 * 1024
    );
    assert!(hybrid.batch_compression_requested());
    assert!(
        hybrid
            .unsupported_report("objects")
            .expect("reported")
            .contains("objects")
    );
    // The leased value route does not carry native compressed batches, so the
    // request is never applied to the index config.
    assert!(hybrid.to_native_config().batch_codec.is_none());
}

#[test]
fn serde_round_trips_and_rejects_unknown_fields() {
    let config = HybridIndexConfig {
        frag_size: 4096,
        relocation_max_reclaim_pct: 25,
        ..HybridIndexConfig::default()
    };

    let yaml = serde_yaml::to_string(&config).expect("serialize");
    let decoded: HybridIndexConfig = serde_yaml::from_str(&yaml).expect("deserialize");
    assert_eq!(decoded.frag_size, 4096);
    assert_eq!(decoded.relocation_max_reclaim_pct, 25);
    assert_eq!(decoded.max_dirty_keys, config.max_dirty_keys);

    assert!(serde_yaml::from_str::<HybridIndexConfig>("unknown_field: 1").is_err());
}

#[test]
fn an_empty_section_uses_the_defaults() {
    let decoded: HybridIndexConfig = serde_yaml::from_str("{}").expect("deserialize");
    let defaults = HybridIndexConfig::default();
    assert_eq!(decoded.frag_size, defaults.frag_size);
    assert_eq!(decoded.max_dirty_keys, defaults.max_dirty_keys);
}

#[test]
fn validate_rejects_zero_sized_fields() {
    for (name, mutate) in [
        (
            "frag_size",
            (|c: &mut HybridIndexConfig| c.frag_size = 0) as fn(&mut HybridIndexConfig),
        ),
        ("wal_file_size", |c: &mut HybridIndexConfig| {
            c.wal_file_size = 0
        }),
        ("max_maps", |c: &mut HybridIndexConfig| c.max_maps = 0),
        ("max_index_maps", |c: &mut HybridIndexConfig| {
            c.max_index_maps = Some(0)
        }),
        ("max_dirty_keys", |c: &mut HybridIndexConfig| {
            c.max_dirty_keys = 0
        }),
        ("num_flusher_threads", |c: &mut HybridIndexConfig| {
            c.num_flusher_threads = 0
        }),
    ] {
        let mut config = HybridIndexConfig::default();
        mutate(&mut config);
        let error = config.validate().expect_err(name);
        assert!(error.to_string().contains(name), "{name}: {error}");
    }
}

#[test]
fn validate_checks_the_auto_shard_fragment_ceiling() {
    let too_large = HybridIndexConfig {
        frag_size: 1024 * 1024,
        index_auto_shard_threshold: Some(1024 * 1024),
        ..HybridIndexConfig::default()
    };
    assert!(too_large.validate().is_err());

    let fits = HybridIndexConfig {
        index_auto_shard_threshold: Some(512 * 1024),
        ..too_large
    };
    fits.validate().expect("half a fragment fits");
}

#[test]
fn a_native_side_wal_configuration_is_refused_by_validate_not_by_a_panic() {
    let mut native = Config::small();
    native.wal_generations = 2;
    let error = HybridIndexConfig::from_native(&native)
        .validate()
        .expect_err("side WALs are not supported");
    assert!(error.to_string().contains("wal_generations = 1"), "{error}");
}

#[test]
fn validate_accepts_native_small_geometry() {
    let config = HybridIndexConfig::from_native(&Config::small());
    config.validate().expect("Config::small is valid");
}

#[test]
fn native_default_is_the_native_config_default_not_suis_values() {
    let native = Config::default();
    let config = HybridIndexConfig::native_default();
    assert_eq!(config.frag_size, native.frag_size);
    assert_eq!(config.max_maps, native.max_maps);
    assert_eq!(config.max_dirty_keys, native.max_dirty_keys);
    assert_eq!(config.snapshot_written_bytes, native.snapshot_written_bytes);
    assert_eq!(
        config.snapshot_unload_threshold,
        native.snapshot_unload_threshold
    );
    assert_eq!(config.num_flusher_threads, native.num_flusher_threads);
    assert_eq!(config.wal_file_size, native.wal_file_size);
    assert_ne!(
        config.frag_size,
        HybridIndexConfig::default().frag_size,
        "Sui's production geometry differs from the native default",
    );
    config.validate().expect("native defaults are valid");
}

#[test]
fn native_auto_sharding_option_passes_through_unchanged() {
    for threshold in [None, Some(4096)] {
        let native = Config {
            index_auto_shard_threshold: threshold,
            ..Config::default()
        };
        let hybrid = HybridIndexConfig::from_native(&native);
        assert_eq!(hybrid.index_auto_shard_threshold, threshold);
        assert_eq!(
            hybrid.to_native_config().index_auto_shard_threshold,
            threshold
        );
        hybrid.validate().expect("native threshold is valid");
    }
}

#[test]
fn a_default_shard_threshold_must_fit_the_fragment_it_is_derived_from() {
    // `None` means native's half-fragment default, so it is subject to the
    // same fragment ceiling: a 32-byte fragment leaves no room for a 16-byte
    // half-fragment blob once framing and alignment are added.
    let config = HybridIndexConfig {
        frag_size: 32,
        direct_io: false,
        ..HybridIndexConfig::default()
    };
    let error = config
        .validate()
        .expect_err("a half-fragment threshold exceeds a tiny fragment's ceiling");
    let message = format!("{error:?}");
    assert!(
        message.contains("index_auto_shard_threshold 16 exceeds the WAL fragment ceiling"),
        "the error must name the resolved threshold and the ceiling: {message}"
    );
    // The explicit "disabled" spelling stays exempt.
    let disabled = HybridIndexConfig {
        frag_size: 32,
        direct_io: false,
        index_auto_shard_threshold: Some(usize::MAX),
        ..HybridIndexConfig::default()
    };
    disabled
        .validate()
        .expect("disabling auto-sharding has no ceiling");
}

/// The hybrid runs one WAL-based pass, so a configuration that asks for
/// native's index-based cell walk is refused at open rather than silently
/// running the other strategy. The default and an explicit `WalBased` open.
#[test]
fn index_based_relocation_is_refused_at_open() {
    use crate::relocation::RelocationStrategy;
    use std::io;

    for target in [None, Some(4096)] {
        let config = HybridIndexConfig {
            relocation_strategy: RelocationStrategy::IndexBased(target),
            ..HybridIndexConfig::default()
        };
        let error = config
            .validate()
            .expect_err("IndexBased must be refused, not substituted by WalBased");
        assert_eq!(
            error.kind(),
            io::ErrorKind::InvalidInput,
            "the refusal is a configuration error: {error:?}"
        );
        assert!(
            error
                .message()
                .contains("index relocation_strategy IndexBased is not supported"),
            "the error names the refused field: {error:?}"
        );
    }
    HybridIndexConfig {
        relocation_strategy: RelocationStrategy::WalBased,
        ..HybridIndexConfig::default()
    }
    .validate()
    .expect("WalBased is the only supported strategy");
}

#[test]
fn index_blob_cache_rows_pass_through_both_bridges() {
    let mut native = Config::small();
    native.index_blob_cache_bytes = Some(8 * 1024 * 1024);
    native.index_blob_cache_min_bytes = 2 * 1024 * 1024;
    let hybrid = HybridIndexConfig::from_native(&native);
    assert_eq!(hybrid.index_blob_cache_bytes, Some(8 * 1024 * 1024));
    assert_eq!(hybrid.index_blob_cache_min_bytes, 2 * 1024 * 1024);
    let back = hybrid.to_native_config();
    assert_eq!(back.index_blob_cache_bytes, Some(8 * 1024 * 1024));
    assert_eq!(back.index_blob_cache_min_bytes, 2 * 1024 * 1024);
    hybrid.validate().expect("native invariants hold");

    // The default is native's: disabled, with a 64 MiB admission floor.
    let default = HybridIndexConfig::default();
    assert_eq!(default.index_blob_cache_bytes, None);
    assert_eq!(default.index_blob_cache_min_bytes, 64 * 1024 * 1024);
    assert_eq!(
        default.to_native_config().index_blob_cache_min_bytes,
        Config::default().index_blob_cache_min_bytes,
    );
}

#[test]
fn validate_checks_the_index_blob_cache_budget() {
    let zero = HybridIndexConfig {
        index_blob_cache_bytes: Some(0),
        ..HybridIndexConfig::default()
    };
    let error = zero
        .validate()
        .expect_err("a zero budget is native's disabled spelling");
    assert_eq!(
        error.to_string(),
        "index_blob_cache_bytes must be non-zero; use None to disable the cache",
    );

    let floor_above_budget = HybridIndexConfig {
        index_blob_cache_bytes: Some(1024),
        index_blob_cache_min_bytes: 2048,
        ..HybridIndexConfig::default()
    };
    let error = floor_above_budget
        .validate()
        .expect_err("every blob would be rejected as oversized");
    assert_eq!(
        error.to_string(),
        "index_blob_cache_min_bytes 2048 exceeds index_blob_cache_bytes 1024: every blob \
         that qualified for admission would be rejected as oversized",
    );

    let fits = HybridIndexConfig {
        index_blob_cache_bytes: Some(2048),
        index_blob_cache_min_bytes: 2048,
        ..HybridIndexConfig::default()
    };
    fits.validate().expect("a floor equal to the budget admits");
}
