use crate::distributed::remote_db::write_core::core::WriteCore;

impl WriteCore {
    pub(in super::super) fn inventory_forced_unstable(&self) -> bool {
        self.test_hooks.lock().retirement_unstable_inventory
    }
}
