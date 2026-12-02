use super::*;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::remote_db::write_core::sequencer::Resolution;
use crate::distributed::types::{BatchId, BatchVersion};
use std::time::Instant;

#[test]
fn uncertain_append_fails_every_slot_without_reclaiming_a_generation() {
    let fixture = Fixture::new();
    let database = fixture.open();
    let core = Arc::clone(&database.core);
    let completion = CoreCompletion::new(&core);
    for sequence in 0..2 {
        assert_eq!(
            core.sequencer.allocate(BatchId {
                database: fixture.config.storage.database,
                operation: fixture.operation(0, sequence),
            }),
            sequence
        );
        core.sequencer
            .transition(sequence, Resolution::Allocated, Resolution::Ready)
            .unwrap();
    }
    let causal = BatchVersion {
        epoch: core.epoch,
        sequence: 1,
    };
    completion.failed(
        0,
        &[0, 1],
        LocalDbError::unknown(causal, "injected uncertain owner append"),
    );
    for sequence in 0..2 {
        let version = BatchVersion {
            epoch: core.epoch,
            sequence,
        };
        let error = core.sequencer.wait(version, Instant::now()).unwrap_err();
        assert_eq!(error.uncertain_version, Some(version));
        assert!(error.message().contains("injected uncertain owner append"));
        assert_eq!(
            core.sequencer.resolution(sequence),
            Some(Resolution::Unknown)
        );
        core.release_sequence(sequence).unwrap();
    }
    assert_eq!(core.sequencer.reuse_next(), 0);
    assert_eq!(core.published_next(), 0);
    assert!(core.ensure_healthy().is_err());
    assert!(core.reads.failed());
    assert!(core.first_failure.get().unwrap().contains("sequence: 1"));
    assert!(core.shutdown().is_err());
}

/// A reservation is all-or-nothing: with one slot left, a frame that needs two
/// is refused whole, so no frame is ever sealed with a partial reservation.
#[test]
fn a_publication_budget_is_all_or_nothing_at_its_bound() {
    let budget = PublicationBudget::new(2);
    let first = budget.take(2);
    assert!(first.is_some(), "the empty budget refused its own capacity");
    assert!(
        budget.take(1).is_none(),
        "the budget admitted a frame beyond its capacity"
    );
    drop(first);
    let again = budget.take(2);
    assert!(
        again.is_some(),
        "dropping an unspent permit did not return both slots"
    );
}

/// The actor returns a slot when it receives the message; the frame's drop
/// returns only the slots it did not spend. A spent slot that came back would
/// let the inbox overfill behind the permit bound.
#[test]
fn a_permit_returns_only_the_slots_its_frame_did_not_spend() {
    let budget = PublicationBudget::new(3);
    let mut permit = budget.take(2).expect("the budget had room for two slots");
    assert!(permit.consume(), "the first reserved message had no slot");
    drop(permit);
    let rest = budget.take(2);
    assert!(
        rest.is_some(),
        "one spent and one unspent slot must leave two free slots"
    );
    assert!(
        budget.take(1).is_none(),
        "a spent slot was returned to the budget"
    );
}
