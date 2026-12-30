use super::super::*;

fn b(v: u64) -> Bytes {
    v.to_be_bytes().to_vec().into()
}

#[test]
fn typed_references_share_native_transaction_without_default_or_order_bounds() {
    // Neither Default nor Ord is needed: version comparison belongs to the
    // receiving index, not to this atomic-publication staging mechanism.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Reference {
        sequence: u64,
        operation: u32,
    }

    let mut logical = PendingTable::<Reference>::new();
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
