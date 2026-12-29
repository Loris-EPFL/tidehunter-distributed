//! Durability of the distributed engine: one contract, the contract of native
//! Tidehunter. [`frontier`] holds the only frontier tracker and the only syncer.
//!
//! A write is confirmed when its own write to the owner completed: its bytes are
//! then in the owner's page cache, so they survive an owner process crash.
//! Earlier positions may still be missing; recovery keeps the prefix before the
//! first one. A confirmation is not kernel crash durable; the coordinator
//! checkpoint references only synced batches, and an explicit flush waits for
//! the synced frontier.
//!
//! No wire or disk format depends on this module.

pub(crate) mod frontier;

#[cfg(test)]
mod tests;
