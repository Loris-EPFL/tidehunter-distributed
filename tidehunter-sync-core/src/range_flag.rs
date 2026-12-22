//! The flag in front of the fresh-range publication barrier.
//!
//! Every publication asks whether a range drop is unresolved before it applies
//! its batch. The barrier state sits behind a mutex; this flag lets a
//! publication skip that mutex while no range drop is pending.
//!
//! # Protocol
//!
//! Every write of the flag happens under the barrier mutex. A range caller
//! [raises](RangeFlag::raise) it **before** it draws its sequence `r` from the
//! sequence counter, an `AcqRel` read-modify-write. The flag is
//! [lowered](RangeFlag::lower) only when the barrier of `r` is released, after
//! `r` published, or when no sequence was drawn.
//!
//! A publication of a sequence `s > r` drew `s` from the same counter after
//! `r`, so the raise happens-before the draw of `s`, and therefore before any
//! publication of `s`: that publication reads the flag raised, or reads a later
//! lower. A later lower comes from the release of the barrier, and the
//! `Acquire` load then sees the range's clear of its cells as done. A flag
//! raised after the draw breaks the first step: a publication of `s` can run
//! between the draw of `r` and the raise, and apply ahead of the range drop.

use crate::sync::{AtomicBool, Ordering};

/// Whether a range drop may be unresolved. See the module documentation for the
/// protocol; a `false` answer is only meaningful under it.
#[derive(Debug)]
pub struct RangeFlag(AtomicBool);

impl Default for RangeFlag {
    fn default() -> Self {
        Self::new()
    }
}

impl RangeFlag {
    /// A lowered flag.
    #[must_use]
    pub fn new() -> Self {
        Self(AtomicBool::new(false))
    }

    /// Raise before the range draws its sequence, under the barrier mutex.
    pub fn raise(&self) {
        // Relaxed: the store is sequenced before the range's `AcqRel` draw,
        // and that draw is what carries it to the publication of every later
        // sequence. The store publishes no other data.
        self.0.store(true, Ordering::Relaxed);
    }

    /// Lower after the barrier is released, or when no sequence was drawn,
    /// under the barrier mutex.
    pub fn lower(&self) {
        // Release: pairs with the Acquire load in `raised`. A publication that
        // reads `false` from this store must see the range's clear, which the
        // releasing thread observed before; `Relaxed` would not order them.
        self.lower_with(Ordering::Release);
    }

    /// Model-only weakened lower: the negative control of the Loom model.
    #[cfg(all(test, feature = "loom"))]
    fn lower_relaxed(&self) {
        self.lower_with(Ordering::Relaxed);
    }

    fn lower_with(&self, order: Ordering) {
        self.0.store(false, order);
    }

    /// Whether the publication must consult the barrier.
    #[must_use]
    pub fn raised(&self) -> bool {
        // Acquire: pairs with `lower`. A `true` answer leads to the mutex, so
        // nothing else is read through it.
        self.0.load(Ordering::Acquire)
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_tests;
#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
