//! Observation counters of the floor, compiled for tests only: this crate's and,
//! through the `observation` feature, the engine's. A build without them keeps
//! no counter and writes none.

#[cfg(any(test, feature = "observation"))]
mod enabled;
#[cfg(any(test, feature = "observation"))]
pub(super) use enabled::Counters;

#[cfg(not(any(test, feature = "observation")))]
pub(super) struct Counters;

#[cfg(not(any(test, feature = "observation")))]
#[expect(clippy::unused_self, reason = "the enabled counters are fields")]
impl Counters {
    pub(super) fn new() -> Self {
        Self
    }

    #[inline]
    pub(super) fn checked(&self) {}

    #[inline]
    pub(super) fn gate_taken(&self) {}
}
