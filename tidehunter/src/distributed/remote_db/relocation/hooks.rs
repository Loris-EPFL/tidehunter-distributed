//! Points at which a test interrupts, pauses, damages or observes a relocation
//! pass. Empty outside tests.

#[cfg(not(test))]
mod disabled {
    use super::super::RelocatedValue;
    use crate::distributed::remote_db::write_core::core::WriteCore;
    use crate::distributed::storage::LocalDbError;

    impl WriteCore {
        /// A stripe's region store and adopted starts are durable; nothing is
        /// retired yet.
        pub(in super::super) fn relocation_stored(&self) -> Result<(), LocalDbError> {
            Ok(())
        }
        /// A stripe is complete; the next one has not copied.
        pub(in super::super) fn relocation_stripe_done(&self) -> Result<(), LocalDbError> {
            Ok(())
        }
        pub(in super::super) fn before_relocation_write(&self, _chunk: &mut [RelocatedValue]) {}
        pub(in super::super) fn after_relocation_write(&self, _chunk: &[RelocatedValue]) {}
        /// Most survivors a stripe lists before it is copied in key order.
        pub(in super::super) fn relocation_list_limit(&self, limit: usize) -> usize {
            limit
        }
        pub(in super::super) fn relocation_listed<T>(&self, _parts: &mut [(u64, Vec<T>)]) {}
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
