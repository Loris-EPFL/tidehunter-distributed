use super::*;

impl Attacher {
    /// Run `open` for the file of `uuid`, once per file.
    pub(super) fn start(&mut self, uuid: [u8; 16], open: impl FnOnce() + Send + 'static) {
        if self.file == Some(uuid)
            || self
                .helper
                .as_ref()
                .is_some_and(|helper| !helper.is_finished())
        {
            return;
        }
        self.join();
        self.helper = std::thread::Builder::new()
            .name("wal-attach".into())
            .spawn(open)
            .ok();
        self.file = Some(uuid);
    }

    pub(super) fn join(&mut self) {
        if let Some(helper) = self.helper.take() {
            // A panicked helper left nothing behind; the switch opens the file.
            let _ = helper.join();
        }
    }
}

impl Drop for Attacher {
    fn drop(&mut self) {
        self.join();
    }
}
