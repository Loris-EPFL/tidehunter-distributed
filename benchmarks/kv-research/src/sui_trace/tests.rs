use super::*;

const SEED: u64 = 7;

fn file(sizes: &[u32], frames: &[u32], lengths: &[u32], reads: &[u32]) -> Vec<u8> {
    let mut bytes = MAGIC.to_vec();
    let header = [sizes.len(), frames.len(), lengths.len(), reads.len()]
        .map(|count| u32::try_from(count).unwrap());
    for words in [&header[..], sizes, frames, lengths, reads] {
        for word in words {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }
    bytes
}

#[test]
fn a_trace_is_refused_when_its_parts_disagree() {
    let good = file(&[100, 9, 5000], &[2, 1], &[2, 1], &[2, 0, 1]);
    let trace = Trace::parse(&good).unwrap();
    assert_eq!(trace.multiget(&trace.reads, 0), [2, 0]);
    assert_eq!(trace.multiget(&trace.reads, 1), [1]);
    assert!(Trace::parse(&good[..good.len() - 1]).is_err());
    assert!(Trace::parse(&[good.as_slice(), &[0]].concat()).is_err());
    for wrong in [
        file(&[100, 9], &[1], &[1], &[0]),
        file(&[100, 0], &[2], &[1], &[0]),
        file(&[100, 9], &[2], &[2], &[0]),
        file(&[100, 9], &[2], &[1], &[2]),
        file(&[100, 9], &[2], &[0, 1], &[0]),
    ] {
        assert!(Trace::parse(&wrong).is_err());
    }
}

#[test]
fn a_shuffled_set_deals_the_same_reads_into_the_same_sizes() {
    let reads: Vec<u32> = (0..1000).collect();
    let trace = Trace::parse(&file(&[1; 1000], &[1000], &[600, 400], &reads)).unwrap();
    let mut shuffled = trace.shuffled(SEED);
    assert_ne!(shuffled, trace.reads);
    assert_eq!(shuffled, trace.shuffled(SEED));
    assert_eq!(trace.multiget(&shuffled, 1).len(), 400);
    shuffled.sort_unstable();
    assert_eq!(shuffled, trace.reads);
}

#[test]
fn a_frame_is_split_only_where_a_batch_limit_needs_it() {
    let sizes = [100, 100, 100, 5000, 100];
    assert_eq!(
        batches(&sizes, 10, 1 << 20),
        std::iter::once(0..5).collect::<Vec<_>>()
    );
    assert_eq!(batches(&sizes, 2, 1 << 20), [0..2, 2..4, 4..5]);
    // A record over the byte limit goes in a batch of its own.
    assert_eq!(batches(&sizes, 10, 1000), [0..3, 3..4, 4..5]);
    assert!(batches(&[], 10, 1000).is_empty());
}

#[test]
fn a_value_of_another_record_or_length_is_told_apart() {
    for size in [1, 7, 8, 9, 709] {
        let value = value_of(SEED, 3, size);
        assert!(is_value_of(&value, SEED, 3, size));
        assert!(!is_value_of(&value[..size - 1], SEED, 3, size));
        if size > 1 {
            assert!(!is_value_of(&value, SEED, 4, size));
        }
        let mut changed = value;
        changed[size - 1] ^= 1;
        assert!(!is_value_of(&changed, SEED, 3, size));
    }
}

#[test]
fn a_loaded_trace_reads_back_every_value_in_both_sets() {
    let directory = tempfile::tempdir().unwrap();
    let sizes: Vec<u32> = (0..300).map(|record| 1 + record * 17 % 900).collect();
    let reads: Vec<u32> = (0..300).rev().collect();
    let trace = Trace::parse(&file(&sizes, &[100, 200], &[1, 9, 290], &reads)).unwrap();
    let options = serde_json::json!({
        "path": directory.path().join("database"), "key_count": 1000
    });
    let config = Config {
        backend: BackendSpec {
            kind: "native".into(),
            options,
        },
        trace: PathBuf::new(),
        seed: SEED,
        max_batch_records: 64,
        max_batch_bytes: 1 << 20,
        max_callers: 4,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let registry = prometheus::Registry::new();
    let backend = runtime
        .block_on(backends::native::open(&config.backend.options, &registry))
        .unwrap();
    let mut replay = Replay {
        backend,
        runtime: runtime.handle().clone(),
        trace,
        shuffled: Vec::new(),
        config,
    };
    let load = replay.load().unwrap();
    assert_eq!(load["records"], 300);
    assert_eq!(load["batches"], 6);
    assert_eq!(load["split_frames"], 2);
    for set in [SetKind::Recorded, SetKind::Shuffled] {
        let found = replay.read(set, 4, 60_000, true).unwrap();
        assert_eq!(found["multigets"], 3, "{found}");
        assert_eq!(found["values"], 300, "{found}");
        assert_eq!(found["wrong"], 0, "{found}");
        assert_eq!(found["missing"], 0, "{found}");
        assert_eq!(found["errors"], 0, "{found}");
        assert_eq!(found["whole_set"], true, "{found}");
        assert_eq!(found["latency_two_or_more"]["count"], 2, "{found}");
    }
    replay.junk(1 << 20, 4).unwrap();
    replay.churn(20, 4).unwrap();
    assert_eq!(
        replay.read(SetKind::Recorded, 1, 60_000, true).unwrap()["values"],
        300
    );
}
