use super::*;

/// Survivors of one stream, `groups` long each, of 10 bytes each.
fn rows(groups: &[usize]) -> Vec<Survivor> {
    groups
        .iter()
        .zip(1..)
        .flat_map(|(&length, sequence)| {
            std::iter::repeat_n(
                Survivor {
                    old_low: 0,
                    old_high: 0,
                    new_low: PENDING as u64,
                    new_high: (PENDING >> 64) as u16,
                    sequence,
                    epoch_keyspace: 1 << 8,
                    len: 10,
                    sum: 0,
                },
                length,
            )
        })
        .collect()
}

/// A page ends between written groups: after its share, before a group that
/// does not fit its room, and inside a group only when no page can hold it.
#[test]
fn a_page_splits_a_written_group_only_when_no_page_holds_it() {
    let rows = rows(&[3, 3, 3]);
    let run = |share, share_bytes, room, empty| page_run(&rows, share, share_bytes, room, empty);
    assert_eq!(run(4, 1000, 100, true), 6, "rows share, rounded to a group");
    assert_eq!(run(100, 40, 100, true), 6, "byte share, rounded to a group");
    assert_eq!(run(100, 1000, 100, true), 9, "the whole stream");
    assert_eq!(run(100, 1000, 5, false), 3, "the second group waits");
    assert_eq!(run(100, 1000, 6, false), 6, "two groups fit exactly");
    assert_eq!(run(100, 1000, 2, false), 0, "no room for the first group");
    assert_eq!(run(100, 1000, 2, true), 2, "no page holds it");
}
