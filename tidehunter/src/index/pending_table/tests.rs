use super::*;
use parking_lot::Mutex;
use rand::prelude::SliceRandom;
use rand::{Rng, thread_rng};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

#[test]
fn typed_references_share_native_transaction_without_default_or_order_bounds() {
    // Neither Default nor Ord is needed: version comparison belongs to the
    // receiving index, not to this atomic-publication staging mechanism.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Reference {
        sequence: u64,
        operation: u32,
    }

    let mut logical = PendingTable::<Reference>::default();
    let mut native = PendingTable::<WalPosition>::default();
    let tx = Transaction::default();
    let first = Reference {
        sequence: 9,
        operation: 0,
    };
    let second = Reference {
        sequence: 9,
        operation: 1,
    };
    let third = Reference {
        sequence: 9,
        operation: 2,
    };
    logical.insert(b(1), first, Some((b(1), b(2))), &tx);
    logical.remove(b(1), second, &tx);
    logical.insert(b(1), third, None, &tx);
    native.insert(b(2), WalPosition::test_value(7), None, &tx);
    assert_eq!(logical.take_committed_for(&b(1)), (vec![], 0));
    assert_eq!(native.take_committed(), (vec![], 0));

    tx.commit();
    let (changes, removed) = logical.take_committed_for(&b(1));
    assert_eq!(removed, 3);
    assert_eq!(logical.len(), 0);
    assert_eq!(
        changes.iter().map(|c| c.value).collect::<Vec<_>>(),
        vec![first, second, third]
    );
    assert_eq!(
        changes.iter().map(|c| c.is_modified).collect::<Vec<_>>(),
        vec![true, false, true]
    );
    assert_eq!(changes[0].lru_update, Some((b(1), b(2))));
    assert_eq!(changes[1].lru_update, None);
    assert_eq!(
        native.take_committed().0[0].value,
        WalPosition::test_value(7)
    );

    // An abandoned transaction drops every reference, including a duplicate
    // key deletion, while keeping the same count semantics as native.
    let abandoned = Transaction::default();
    logical.insert(b(1), first, None, &abandoned);
    logical.remove(b(1), second, &abandoned);
    native.remove(b(2), WalPosition::test_value(8), &abandoned);
    drop(abandoned);
    assert_eq!(logical.take_committed(), (vec![], 2));
    assert_eq!(native.take_committed(), (vec![], 1));
    assert_eq!(logical.len(), 0);
}

#[test]
fn pending_table_tests() {
    let mut table = PendingTable::default();
    let tx1 = Transaction::default();
    let tx2 = Transaction::default();

    table.insert(b(1), WalPosition::test_value(0), None, &tx1);
    table.insert(b(1), WalPosition::test_value(1), None, &tx2);
    table.insert(b(2), WalPosition::test_value(2), None, &tx2);
    let (committed, removed) = table.take_committed();
    assert_eq!(committed.len(), 0);
    assert_eq!(removed, 0);
    assert_eq!(table.len(), 3);
    drop(tx1); // drop tx1 without committing it
    // Nothing is committed but table len is reduced by 1 since tx1 update is discarded now
    let (committed, removed) = table.take_committed();
    assert_eq!(committed.len(), 0);
    assert_eq!(removed, 1);
    assert_eq!(table.len(), 2);

    tx2.commit(); // Commit tx2

    let (mut committed, removed) = table.take_committed();
    // 2 values are committed and table is now empty(no more pending update).
    assert_eq!(committed.len(), 2);
    assert_eq!(removed, 2);
    committed.sort_by_key(|c| c.key.clone());
    assert_eq!(table.len(), 0);
    assert_eq!(
        &committed[0],
        &CommittedChange {
            key: b(1),
            is_modified: true,
            value: WalPosition::test_value(1),
            lru_update: None,
        }
    );

    assert_eq!(
        &committed[1],
        &CommittedChange {
            key: b(2),
            is_modified: true,
            value: WalPosition::test_value(2),
            lru_update: None,
        }
    );

    // test take_committed_for
    let tx3 = Transaction::default();
    table.insert(b(3), WalPosition::test_value(3), None, &tx3);
    table.insert(b(4), WalPosition::test_value(4), None, &tx3);
    tx3.commit();
    let (committed, removed) = table.take_committed_for(&b(3));
    assert_eq!(committed.len(), 1);
    assert_eq!(removed, 1);
    assert_eq!(table.data.len(), 1);
    assert_eq!(table.len(), 1);
    assert_eq!(
        &committed[0],
        &CommittedChange {
            key: b(3),
            is_modified: true,
            value: WalPosition::test_value(3),
            lru_update: None,
        }
    );
    let (committed, removed) = table.take_committed();
    assert_eq!(committed.len(), 1);
    assert_eq!(removed, 1);
    assert_eq!(table.data.len(), 0);
    assert_eq!(table.len(), 0);
    assert_eq!(
        &committed[0],
        &CommittedChange {
            key: b(4),
            is_modified: true,
            value: WalPosition::test_value(4),
            lru_update: None,
        }
    );
}

#[test]
fn pending_table_concurrent_test() {
    let num_tables = 32;
    let num_mutators = 16;
    let iterations = 5000;
    let tables: Vec<_> = (0..num_tables)
        .map(|_| Arc::new(Mutex::new(PendingTable::<WalPosition>::default())))
        .collect();
    let (senders, receivers): (Vec<_>, Vec<_>) =
        tables.iter().map(|_| mpsc::channel::<Vec<u64>>()).unzip();
    let threads: Vec<_> = tables
        .clone()
        .into_iter()
        .zip(receivers)
        .enumerate()
        .map(|(id, (table, receiver))| {
            thread::spawn(move || {
                let mut committed = HashSet::new();
                while let Ok(expected_to_commit) = receiver.recv() {
                    let (changes, _removed) = table.lock().take_committed();
                    for c in changes {
                        println!("[{id}] committed {}", c.value.offset());
                        committed.insert(c.value.offset());
                    }
                    for num in expected_to_commit.into_iter() {
                        if !committed.remove(&num) {
                            println!("[{id}] Expected {num} to be committed but it is not");
                            std::process::exit(1);
                        };
                    }
                }
                if !committed.is_empty() {
                    panic!(
                        "[{id}] something is committed but should not be: {:?}",
                        committed
                    );
                }
            })
        })
        .collect();
    let max_transactions = 32;
    let senders = Arc::new(senders);
    let tables = Arc::new(tables);
    let mut mutator_threads = vec![];
    for _ in 0..num_mutators {
        let senders = Arc::clone(&senders);
        let tables = Arc::clone(&tables);
        let thread = thread::spawn(move || {
            let mut transactions: Vec<(Vec<u64>, Transaction)> = vec![];
            let mut rng = thread_rng();
            for _ in 0..iterations {
                let (transaction_changes, transaction) = if rng.gen_bool(
                    (max_transactions - transactions.len()) as f64 / (max_transactions as f64),
                ) {
                    println!("new txn(total {})", transactions.len());
                    transactions.push(Default::default());
                    transactions.last_mut().unwrap()
                } else {
                    println!("existing txn");
                    transactions.choose_mut(&mut rng).unwrap()
                };
                let num: u64 = rng.r#gen();
                transaction_changes.push(num);
                let table = tables.get(num as usize % tables.len()).unwrap();
                table.lock().insert(
                    Bytes::from(num.to_be_bytes()),
                    WalPosition::test_value(num),
                    None,
                    transaction,
                );

                let transaction_to_commit = rng.gen_range(0..(transactions.len() * 4));
                if transaction_to_commit >= transactions.len() {
                    continue;
                }
                println!("Committing random txn");
                let (nums_to_commit, transaction_to_commit) =
                    transactions.remove(transaction_to_commit);
                let mut tables_to_commit: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
                for num_to_commit in nums_to_commit.iter() {
                    tables_to_commit
                        .entry((*num_to_commit as usize) % tables.len())
                        .or_default()
                        .push(*num_to_commit);
                }
                println!("Committing");
                transaction_to_commit.commit();
                for (table_id, message) in tables_to_commit {
                    println!("Sending to {table_id}: {message:?}");
                    senders[table_id].send(message).unwrap();
                }
            }
        });
        mutator_threads.push(thread);
    }
    for thread in mutator_threads {
        thread.join().unwrap();
    }
    drop(senders);
    println!("Waiting for threads");
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
fn pending_table_shrinks_when_drained() {
    // Fully drained: the map is freed.
    let mut table = PendingTable::default();
    let transaction = Transaction::default();
    for i in 0..100_000u64 {
        table.insert(b(i), WalPosition::test_value(i), None, &transaction);
    }
    assert!(table.data.capacity() >= 100_000);
    transaction.commit();
    let (committed, removed) = table.take_committed();
    assert_eq!(committed.len(), 100_000);
    assert_eq!(removed, 100_000);
    assert_eq!(table.len(), 0);
    assert_eq!(table.data.capacity(), 0);

    // One update still pending: the map shrinks around it instead of
    // keeping the batch's buckets.
    let committed_tx = Transaction::default();
    let pending_tx = Transaction::default();
    for i in 0..100_000u64 {
        table.insert(b(i), WalPosition::test_value(i), None, &committed_tx);
    }
    table.insert(b(u64::MAX), WalPosition::test_value(1), None, &pending_tx);
    committed_tx.commit();
    let (committed, removed) = table.take_committed();
    assert_eq!(committed.len(), 100_000);
    assert_eq!(removed, 100_000);
    assert_eq!(table.len(), 1);
    assert!(table.data.capacity() < SHRINK_MIN_CAPACITY);
    pending_tx.commit();
    let (committed, _) = table.take_committed_for(&b(u64::MAX));
    assert_eq!(committed.len(), 1);
    assert_eq!(table.len(), 0);

    // Drained one key at a time through the single-key path.
    let transaction = Transaction::default();
    for i in 0..4_096u64 {
        table.insert(b(i), WalPosition::test_value(i), None, &transaction);
    }
    assert!(table.data.capacity() >= 4_096);
    transaction.commit();
    for i in 0..4_096u64 {
        let (committed, removed) = table.take_committed_for(&b(i));
        assert_eq!(committed.len(), 1);
        assert_eq!(removed, 1);
    }
    assert_eq!(table.len(), 0);
    assert!(table.data.capacity() < SHRINK_MIN_CAPACITY);

    // A map below the threshold keeps its buckets across a drain (a
    // shrink of an empty map would free them).
    let transaction = Transaction::default();
    for i in 0..100u64 {
        table.insert(b(i), WalPosition::test_value(i), None, &transaction);
    }
    transaction.commit();
    let (committed, _) = table.take_committed();
    assert_eq!(committed.len(), 100);
    assert_eq!(table.len(), 0);
    assert!(table.data.capacity() >= SHRINK_MIN_CAPACITY / 2);
}

fn b(v: u64) -> Bytes {
    v.to_be_bytes().to_vec().into()
}
