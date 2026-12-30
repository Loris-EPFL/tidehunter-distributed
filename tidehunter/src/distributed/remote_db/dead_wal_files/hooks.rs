//! Points at which a test disturbs a retirement. Empty outside tests.

#[cfg(not(test))]
mod disabled {
    use crate::distributed::remote_db::write_core::core::WriteCore;

    impl WriteCore {
        /// Whether every inventory page counts as unstable, as during an owner
        /// file roll.
        pub(in super::super) fn inventory_forced_unstable(&self) -> bool {
            false
        }
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
