// Micro-benchmarks comparing the V4 (48-byte) and V5 (28-byte) hybrid index
// positions on every path the parity design gates: lookup, insert, flush
// serialize, read resolve, relocation copy/rekey, replay flat build/decode and
// read-cache hit/miss.
//
// Run with:
//   cargo bench --features test-utils,experimental-distributed \
//       --bench hybrid_position_benchmarks

use bytes::{Buf, BufMut, BytesMut};
use criterion::{BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use tidehunter::distributed::types::{BatchVersion, MutationVersion, PhysicalValueAddress};
use tidehunter::key_shape::{KeyShape, KeySpaceDesc, KeyType};
use tidehunter::minibytes::Bytes;
use tidehunter::test_utils::{
    IndexCut, IndexEntryKind, IndexFormat, IndexPosition, IndexTable, LocationTable, ReadCache,
    StreamLocation, VersionPosition,
};

const N: usize = 100_000;
const LOOKUP_KEYS: usize = 1_000;

fn make_key(i: usize) -> Bytes {
    let mut k = vec![0u8; 32];
    k[24..].copy_from_slice(&(i as u64).to_be_bytes());
    Bytes::from(k)
}

fn keyspace() -> KeySpaceDesc {
    let shape = KeyShape::new_single_config_indexing(
        tidehunter::key_shape::KeyIndexing::fixed(32),
        16,
        KeyType::uniform(16),
        Default::default(),
    );
    shape.iter_ks().next().expect("one keyspace").clone()
}

// ---- V4 (48-byte) reference position ----

#[derive(Clone, Copy, Debug)]
struct V4Position {
    batch: BatchVersion,
    operation_index: u32,
    payload_crc: u32,
    address: PhysicalValueAddress,
}

#[derive(Clone, Copy, Debug)]
struct TaggedV4Position {
    position: V4Position,
    kind: IndexEntryKind,
}

impl V4Position {
    const fn key(self) -> (BatchVersion, u32) {
        (self.batch, self.operation_index)
    }

    fn same_physical(&self, other: &Self) -> bool {
        self.batch == other.batch
            && self.operation_index == other.operation_index
            && self.payload_crc == other.payload_crc
            && self.address == other.address
    }
}

impl PartialEq for V4Position {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for V4Position {}
impl PartialOrd for V4Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for V4Position {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}
impl Hash for V4Position {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl TaggedV4Position {
    const fn key(self) -> (BatchVersion, u32, IndexEntryKind) {
        (self.position.batch, self.position.operation_index, self.kind)
    }
}
impl PartialEq for TaggedV4Position {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for TaggedV4Position {}
impl PartialOrd for TaggedV4Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TaggedV4Position {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}
impl Hash for TaggedV4Position {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl IndexPosition for V4Position {
    type Cut = BatchVersion;
    type Tagged = TaggedV4Position;

    const LENGTH: usize = 48;

    const INVALID: Self = Self {
        batch: <BatchVersion as IndexCut>::NONE,
        operation_index: 0,
        payload_crc: 0,
        address: PhysicalValueAddress {
            partition: 0,
            segment_generation: 0,
            offset: u64::MAX,
            len: u32::MAX,
        },
    };

    fn is_valid(self) -> bool {
        self.batch != <BatchVersion as IndexCut>::NONE
    }
    fn frontier(self) -> Self::Cut {
        self.batch
    }
    fn below(self, cut: Self::Cut) -> bool {
        self.is_valid() && cut != <BatchVersion as IndexCut>::NONE && self.batch < cut
    }
    fn precedes(self, other: Self) -> bool {
        self.key() < other.key()
    }
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        buf.put_u32((u32::from(kind) << 30) | self.operation_index);
        buf.put_u64(self.batch.epoch);
        buf.put_u64(self.batch.sequence);
        buf.put_u32(self.payload_crc);
        buf.put_u32(self.address.partition);
        buf.put_u64(self.address.segment_generation);
        buf.put_u64(self.address.offset);
        buf.put_u32(self.address.len);
    }
    fn read_flat<B: Buf>(buf: &mut B) -> (Self, u8) {
        let packed = buf.get_u32();
        let kind = (packed >> 30) as u8;
        let operation_index = packed & ((1 << 30) - 1);
        let epoch = buf.get_u64();
        let sequence = buf.get_u64();
        let payload_crc = buf.get_u32();
        let partition = buf.get_u32();
        let segment_generation = buf.get_u64();
        let offset = buf.get_u64();
        let len = buf.get_u32();
        (
            Self {
                batch: BatchVersion { epoch, sequence },
                operation_index,
                payload_crc,
                address: PhysicalValueAddress {
                    partition,
                    segment_generation,
                    offset,
                    len,
                },
            },
            kind,
        )
    }
    fn tag(self, kind: IndexEntryKind) -> Self::Tagged {
        TaggedV4Position {
            position: self,
            kind,
        }
    }
    fn untag(tagged: Self::Tagged) -> (Self, IndexEntryKind) {
        (tagged.position, tagged.kind)
    }
    fn tagged_same_physical(a: Self::Tagged, b: Self::Tagged) -> bool {
        a.kind == b.kind && a.position.same_physical(&b.position)
    }
    fn committed_cut(old: Self::Cut, new: Self::Cut) -> Self::Cut {
        old.max(new)
    }
    fn anchor_cut(first: Self, bound: impl FnOnce() -> Self::Cut) -> Self::Cut {
        first.batch.min(bound())
    }
    fn write_blob<B: BufMut>(&self, buf: &mut B) {
        self.write_flat(0, buf);
    }
    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        Self::read_flat(buf).0
    }
}

fn v4_position(i: usize) -> V4Position {
    V4Position {
        batch: BatchVersion {
            epoch: 1,
            sequence: i as u64,
        },
        operation_index: 0,
        payload_crc: i as u32,
        address: PhysicalValueAddress {
            partition: (i % 1024) as u32,
            segment_generation: 1,
            offset: (i as u64) * 64,
            len: 64,
        },
    }
}

fn v5_position(i: usize) -> VersionPosition {
    VersionPosition::from_parts(
        BatchVersion {
            epoch: 1,
            sequence: i as u64,
        },
        (i % 1024) as u32,
        (i as u64) * 64,
        64,
        0,
        i as u32,
    )
    .expect("valid benchmark position")
}

fn build_table<P: IndexPosition>(ks: &KeySpaceDesc, make: impl Fn(usize) -> P) -> IndexTable<P> {
    let mut seed = IndexTable::default();
    for i in 0..N {
        seed.insert(make_key(i), make(i));
    }
    let mut out = BytesMut::new();
    seed.serialize_index_entries(ks, &mut out);
    IndexTable::deserialize_index_entries(ks, Bytes::from(out.to_vec()))
}

fn bench_lookup(c: &mut Criterion, ks: &KeySpaceDesc) {
    let mut group = c.benchmark_group("hybrid_lookup");
    let keys: Vec<Bytes> = (0..LOOKUP_KEYS).map(|i| make_key(i * (N / LOOKUP_KEYS))).collect();
    let v4 = build_table(ks, v4_position);
    let v5 = build_table(ks, v5_position);
    group.throughput(Throughput::Elements(LOOKUP_KEYS as u64));
    group.bench_function(BenchmarkId::new("v4_48b", N), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for key in &keys {
                acc += usize::from(v4.get(key).is_some());
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("v5_28b", N), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for key in &keys {
                acc += usize::from(v5.get(key).is_some());
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_insert(c: &mut Criterion, ks: &KeySpaceDesc) {
    let mut group = c.benchmark_group("hybrid_insert");
    let keys: Vec<Bytes> = (0..N).map(make_key).collect();
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function(BenchmarkId::new("v4_48b", N), |b| {
        b.iter_batched(
            || (IndexTable::<V4Position>::default(), keys.clone()),
            |(mut table, keys)| {
                for (i, key) in keys.into_iter().enumerate() {
                    table.insert(key, v4_position(i));
                }
                black_box(table)
            },
            criterion::BatchSize::SmallInput,
        );
    });
    group.bench_function(BenchmarkId::new("v5_28b", N), |b| {
        b.iter_batched(
            || (IndexTable::<VersionPosition>::default(), keys.clone()),
            |(mut table, keys)| {
                for (i, key) in keys.into_iter().enumerate() {
                    table.insert(key, v5_position(i));
                }
                black_box(table)
            },
            criterion::BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_flush_serialize(c: &mut Criterion, ks: &KeySpaceDesc) {
    let mut group = c.benchmark_group("hybrid_flush_serialize");
    let v4 = build_table(ks, v4_position);
    let v5 = build_table(ks, v5_position);
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function(BenchmarkId::new("v4_48b", N), |b| {
        b.iter(|| black_box(ks.index_format().serialize_index(&v4, ks)));
    });
    group.bench_function(BenchmarkId::new("v5_28b", N), |b| {
        b.iter(|| black_box(ks.index_format().serialize_index(&v5, ks)));
    });
    group.finish();
}

fn bench_read_resolve(c: &mut Criterion) {
    let mut group = c.benchmark_group("hybrid_read_resolve");
    let stored: Vec<StreamLocation> = (0..1024)
        .map(|i| StreamLocation {
            partition: i,
            generation: 1,
        })
        .collect();
    let partitions: Vec<u32> = (0..1024).collect();
    let locations = LocationTable::from_stored(&stored, &partitions).expect("location table");
    // V4 resolved the owner lane through a partition HashMap; V5 resolves the
    // location ID with one array load. Compare the same work: one lookup plus
    // the offset read.
    let partition_slots: HashMap<u32, usize> = partitions
        .iter()
        .enumerate()
        .map(|(slot, partition)| (*partition, slot))
        .collect();
    let v4: Vec<V4Position> = (0..LOOKUP_KEYS).map(v4_position).collect();
    let v5: Vec<VersionPosition> = (0..LOOKUP_KEYS).map(v5_position).collect();
    group.throughput(Throughput::Elements(LOOKUP_KEYS as u64));
    group.bench_function(BenchmarkId::new("v4_48b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for position in &v4 {
                let slot = partition_slots
                    .get(&position.address.partition)
                    .copied()
                    .unwrap_or(0);
                acc += position.address.offset + slot as u64;
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("v5_28b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0u64;
            for position in &v5 {
                let entry = locations
                    .resolve(position.location_id())
                    .expect("resolves");
                acc += position.offset() + entry.owner_slot as u64;
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_relocation(c: &mut Criterion) {
    let mut group = c.benchmark_group("hybrid_relocation");
    let stored: Vec<StreamLocation> = (0..1024)
        .map(|i| StreamLocation {
            partition: i,
            generation: 1,
        })
        .collect();
    let partitions: Vec<u32> = (0..1024).collect();
    let locations = LocationTable::from_stored(&stored, &partitions).expect("location table");
    let v4: Vec<V4Position> = (0..LOOKUP_KEYS).map(v4_position).collect();
    let v5: Vec<VersionPosition> = (0..LOOKUP_KEYS).map(v5_position).collect();
    // The reverse stream lookup is once per stream, not once per member.
    let relocated_location_ids: Vec<u32> = (0..LOOKUP_KEYS)
        .map(|i| {
            locations
                .location_id((i % 1024) as u32, 1)
                .expect("relocated stream is in the location table")
        })
        .collect();
    let value = Bytes::from(vec![0u8; 64]);
    let seed_cache = || {
        let cache = ReadCache::new(1 << 20);
        for position in &v5 {
            let version = MutationVersion {
                batch: position.batch(),
                operation_index: position.operation_index(),
            };
            let prepared = cache.prepare(CacheAddress::from(*position), version, 0, &value);
            assert!(
                cache.insert_prepared(prepared),
                "cache admits the seed entry"
            );
        }
        cache
    };
    group.throughput(Throughput::Elements(LOOKUP_KEYS as u64));
    // V4 relocation did no cache work: the cache key was the logical identity,
    // which a re-point does not change. The V4 side is the CAS alone.
    group.bench_function(BenchmarkId::new("v4_48b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for (i, old) in v4.iter().enumerate() {
                let new = V4Position {
                    address: PhysicalValueAddress {
                        partition: (i % 1024) as u32,
                        segment_generation: 1,
                        offset: (i as u64) * 64 + 4096,
                        len: 64,
                    },
                    ..*old
                };
                let same = V4Position::tagged_same_physical(
                    old.tag(IndexEntryKind::Clean),
                    new.tag(IndexEntryKind::Clean),
                );
                acc += usize::from(same);
            }
            black_box(acc)
        });
    });
    // V5 CAS alone, to separate the rekey cost from the CAS cost.
    group.bench_function(BenchmarkId::new("v5_cas_only_28b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for (i, old) in v5.iter().enumerate() {
                let new = old
                    .repointed_to(
                        relocated_location_ids[i],
                        (i as u64) * 64 + 4096,
                        64,
                    )
                    .expect("valid relocated position");
                let same = <VersionPosition as IndexPosition>::tagged_same_physical(
                    old.tag(IndexEntryKind::Clean),
                    new.tag(IndexEntryKind::Clean),
                );
                acc += usize::from(same);
            }
            black_box(acc)
        });
    });
    // V5 relocation is the CAS plus the new cache rekey (extra work the V4
    // cache did not need). Compare this total against `v4_48b`; if it is
    // slower, the rekey is the regression. `iter_batched_ref` keeps the cache
    // setup and drop outside the timed routine.
    group.bench_function(BenchmarkId::new("v5_28b", LOOKUP_KEYS), |b| {
        b.iter_batched_ref(
            seed_cache,
            |cache| {
                let mut acc = 0usize;
                for (i, old) in v5.iter().enumerate() {
                    let new = old
                        .repointed_to(
                            relocated_location_ids[i],
                            (i as u64) * 64 + 4096,
                            64,
                        )
                        .expect("valid relocated position");
                    let same = <VersionPosition as IndexPosition>::tagged_same_physical(
                        old.tag(IndexEntryKind::Clean),
                        new.tag(IndexEntryKind::Clean),
                    );
                    cache.rekey(CacheAddress::from(*old), CacheAddress::from(new), 0);
                    acc += usize::from(same);
                }
                black_box(acc)
            },
            criterion::BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn bench_replay_flat(c: &mut Criterion) {
    let mut group = c.benchmark_group("hybrid_replay_flat");
    let v4: Vec<V4Position> = (0..N).map(v4_position).collect();
    let v5: Vec<VersionPosition> = (0..N).map(v5_position).collect();
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function(BenchmarkId::new("build_v4_48b", N), |b| {
        b.iter(|| {
            let mut buf = BytesMut::with_capacity(N * 48);
            for position in &v4 {
                position.write_flat(0, &mut buf);
            }
            black_box(buf)
        });
    });
    group.bench_function(BenchmarkId::new("build_v5_28b", N), |b| {
        b.iter(|| {
            let mut buf = BytesMut::with_capacity(N * 28);
            for position in &v5 {
                position.write_flat(0, &mut buf);
            }
            black_box(buf)
        });
    });
    let mut v4_rows = BytesMut::with_capacity(N * 48);
    for position in &v4 {
        position.write_flat(0, &mut v4_rows);
    }
    let v4_rows = v4_rows.freeze();
    let mut v5_rows = BytesMut::with_capacity(N * 28);
    for position in &v5 {
        position.write_flat(0, &mut v5_rows);
    }
    let v5_rows = v5_rows.freeze();
    group.bench_function(BenchmarkId::new("decode_v4_48b", N), |b| {
        b.iter(|| {
            let mut row = &v4_rows[..];
            let mut acc = 0u64;
            for _ in 0..N {
                let (position, _) = V4Position::read_flat(&mut row);
                acc += position.address.offset;
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("decode_v5_28b", N), |b| {
        b.iter(|| {
            let mut row = &v5_rows[..];
            let mut acc = 0u64;
            for _ in 0..N {
                let (position, _) = VersionPosition::read_flat(&mut row);
                acc += position.offset();
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_read_cache(c: &mut Criterion) {
    let mut group = c.benchmark_group("hybrid_read_cache");
    let v4: Vec<V4Position> = (0..LOOKUP_KEYS).map(v4_position).collect();
    let v5: Vec<VersionPosition> = (0..LOOKUP_KEYS).map(v5_position).collect();
    let value = Bytes::from(vec![0u8; 64]);
    // V4 cache key: (MutationVersion, keyspace). V5 cache key: CacheAddress.
    let mut v4_cache: HashMap<(MutationVersion, u8), Bytes> = HashMap::new();
    for position in &v4 {
        v4_cache.insert(
            (
                MutationVersion {
                    batch: position.batch,
                    operation_index: position.operation_index,
                },
                0,
            ),
            value.clone(),
        );
    }
    let v5_cache = ReadCache::new(1 << 20);
    for position in &v5 {
        let version = MutationVersion {
            batch: position.batch(),
            operation_index: position.operation_index(),
        };
        let prepared = v5_cache.prepare(CacheAddress::from(*position), version, 0, &value);
        assert!(
            v5_cache.insert_prepared(prepared),
            "cache admits the seed entry"
        );
    }
    let v4_miss = (
        MutationVersion {
            batch: BatchVersion {
                epoch: 99,
                sequence: 99,
            },
            operation_index: 0,
        },
        0,
    );
    let v5_miss = CacheAddress::from(
        VersionPosition::from_parts(
            BatchVersion {
                epoch: 99,
                sequence: 99,
            },
            0,
            0,
            64,
            0,
            0,
        )
        .expect("valid miss position"),
    );
    group.throughput(Throughput::Elements(LOOKUP_KEYS as u64));
    group.bench_function(BenchmarkId::new("hit_v4_48b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for position in &v4 {
                let key = (
                    MutationVersion {
                        batch: position.batch,
                        operation_index: position.operation_index,
                    },
                    0,
                );
                acc += usize::from(v4_cache.get(&key).is_some());
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("hit_v5_28b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for position in &v5 {
                acc += usize::from(
                    v5_cache
                        .get(CacheAddress::from(*position), 0)
                        .is_some(),
                );
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("miss_v4_48b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for _ in 0..LOOKUP_KEYS {
                acc += usize::from(v4_cache.get(&v4_miss).is_some());
            }
            black_box(acc)
        });
    });
    group.bench_function(BenchmarkId::new("miss_v5_28b", LOOKUP_KEYS), |b| {
        b.iter(|| {
            let mut acc = 0usize;
            for _ in 0..LOOKUP_KEYS {
                acc += usize::from(v5_cache.get(v5_miss, 0).is_some());
            }
            black_box(acc)
        });
    });
    group.finish();
}

fn bench_hybrid_positions(c: &mut Criterion) {
    let ks = keyspace();
    bench_lookup(c, &ks);
    bench_insert(c, &ks);
    bench_flush_serialize(c, &ks);
    bench_read_resolve(c);
    bench_relocation(c);
    bench_replay_flat(c);
    bench_read_cache(c);
}

criterion_group!(benches, bench_hybrid_positions);
criterion_main!(benches);
