//! The published watermark and its sharded park.
//!
//! The protocol lives in `tidehunter-sync-core` so its wake ordering can be
//! executed by the `shuttle` scheduler; this module keeps the engine's import
//! path stable. The core documents the `Release` store, the 16 shard gates and
//! the registration order that rules out a lost wakeup.

pub(crate) use tidehunter_sync_core::floor::{FloorWait, PublishedFloor};
