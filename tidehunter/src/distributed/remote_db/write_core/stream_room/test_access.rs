use super::*;

impl StreamRoom {
    pub(in crate::distributed::remote_db) fn set_limits_for_test(
        &self,
        byte_limit: u64,
        file_limit: u64,
        reserve: u64,
    ) {
        self.byte_limit.store(byte_limit, Relaxed);
        self.file_limit.store(file_limit, Relaxed);
        self.reserve.store(reserve, Relaxed);
    }

    #[cfg(feature = "test_methods")]
    pub(in crate::distributed::remote_db) fn set_controller_window_for_test(&self, bytes: u64) {
        self.controller_window.store(bytes, Relaxed);
    }
}
