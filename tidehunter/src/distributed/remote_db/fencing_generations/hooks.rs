//! Points at which a test crashes or stalls the trim transaction, the archive
//! retirement included. Empty outside tests.

#[cfg(not(test))]
#[derive(Clone, Copy)]
pub(in crate::distributed::remote_db) struct TrimHooks;

#[cfg(not(test))]
mod disabled {
    use super::TrimHooks;
    use crate::distributed::remote_db::write_core::core::WriteCore;
    use crate::distributed::storage::LocalDbError;
    use crate::distributed::tcp::{ArchiveRetirementVictim, Client};
    use parking_lot::Mutex;
    use std::time::Instant;

    impl TrimHooks {
        pub(in crate::distributed::remote_db) fn new() -> Self {
            Self
        }
        /// The archive retirement helper returned; no trim intent yet.
        pub(in crate::distributed::remote_db) fn before_commit(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// The trim intent is durable; no owner has trimmed.
        pub(in crate::distributed::remote_db) fn after_commit(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// How many owners are asked to trim.
        pub(in crate::distributed::remote_db) fn owners_to_trim(self, owners: usize) -> usize {
            owners
        }
        pub(in crate::distributed::remote_db) fn after_owner_acks(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// The cut truncation is forgotten; `trim_pending` is still set.
        pub(in crate::distributed::remote_db) fn before_clear(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// The archive retirement requests were accepted, none acknowledged.
        pub(in crate::distributed::remote_db) fn after_retire_request(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// The deadline of the archive retirement acknowledgements.
        pub(in crate::distributed::remote_db) fn ack_deadline(self, deadline: Instant) -> Instant {
            deadline
        }
        /// Before the first archive retirement acknowledgement of owner `node`.
        pub(in crate::distributed::remote_db) fn before_ack(
            self,
            _core: &WriteCore,
            _node: usize,
            _client: &Mutex<Client>,
            _chunks: &[(u64, Vec<ArchiveRetirementVictim>)],
            _map_revision: u64,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// Every file is acknowledged and removed; no archive shard is deleted.
        pub(in crate::distributed::remote_db) fn before_shard_delete(
            self,
            _core: &WriteCore,
        ) -> Result<(), LocalDbError> {
            Ok(())
        }
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(in crate::distributed::remote_db) use enabled::{ACK_STALL, TrimCrash, TrimHooks};
