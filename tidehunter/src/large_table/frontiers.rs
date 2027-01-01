use super::Loader;
use crate::index::position::{IndexCut, IndexPosition};

/// What a write to a cell reads from its loader, for a position whose cut has
/// no byte meaning; a [`LastProcessed`] cut needs none of it.
///
/// [`LastProcessed`]: crate::wal::position::LastProcessed
pub(crate) trait WriteFrontiers<P: IndexPosition> {
    fn anchor_bound(&self) -> P::Cut;
    fn flushed_at(&self, cut: P::Cut) -> u64;
    /// The frontier below which a newer version supersedes an older one.
    fn settled(&self) -> P::Cut;
}

impl<P: IndexPosition, L: Loader<P>> WriteFrontiers<P> for &L {
    fn anchor_bound(&self) -> P::Cut {
        self.insert_anchor_bound()
    }

    fn flushed_at(&self, cut: P::Cut) -> u64 {
        self.flushed_at_bytes(cut)
    }

    fn settled(&self) -> P::Cut {
        self.last_processed_wal_position()
    }
}

/// For a native database where no loader is at hand: a [`LastProcessed`] cut
/// reads none of it.
///
/// [`LastProcessed`]: crate::wal::position::LastProcessed
#[derive(Clone, Copy)]
pub(super) struct NoFrontiers;

impl<P: IndexPosition> WriteFrontiers<P> for NoFrontiers {
    fn anchor_bound(&self) -> P::Cut {
        P::Cut::NONE
    }

    fn flushed_at(&self, cut: P::Cut) -> u64 {
        cut.byte_position()
    }

    fn settled(&self) -> P::Cut {
        P::Cut::NONE
    }
}
