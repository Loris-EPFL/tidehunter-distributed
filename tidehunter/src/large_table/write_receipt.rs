use crate::index::position::IndexPosition;
use crate::wal::position::WalPosition;
use crate::wal::tracker::WalGuard;

/// What a write hands the index once the value is in the log: the position to
/// index and, by being dropped, the release of what holds the frontier back
/// until the index insert is done. A native write passes its [`WalGuard`]; a
/// position without a guard passes itself.
#[doc(hidden)]
pub trait WriteReceipt {
    type Position: IndexPosition;
    fn position(&self) -> Self::Position;
}

impl WriteReceipt for WalGuard {
    type Position = WalPosition;

    #[inline]
    fn position(&self) -> WalPosition {
        *self.wal_position()
    }
}

impl<P: IndexPosition> WriteReceipt for P {
    type Position = P;

    #[inline]
    fn position(&self) -> P {
        *self
    }
}
