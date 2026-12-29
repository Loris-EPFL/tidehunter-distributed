//! The ordinary-file stand-in for configfs that test builds drive the manager
//! over. A production build has no fixture manager, so these are never needed.
use super::LiveTargetManager;
use std::io;
use std::path::Path;

impl LiveTargetManager {
    #[inline]
    pub(super) fn fixture_attributes(&self, _relative: &Path) -> io::Result<()> {
        Ok(())
    }

    #[inline]
    pub(super) fn fixture_remove_attributes(&self, _relative: &Path) -> io::Result<()> {
        Ok(())
    }

    #[inline]
    pub(super) fn fixture_write_protect_file(
        &self,
        _relative: &Path,
        _path: &Path,
    ) -> io::Result<()> {
        Ok(())
    }
}
