use super::Ring;
use std::io;

impl Ring {
    /// Enter once for the first `count` queued entries only, as a kernel that
    /// takes part of a submission does.
    pub(crate) fn submit_first(&mut self, count: u32) -> io::Result<usize> {
        // SAFETY: the entries were queued by `push`, which published them and
        // whose caller keeps their buffers and descriptors valid until
        // completion; no argument pointer is passed.
        unsafe {
            self.ring
                .submitter()
                .enter::<libc::sigset_t>(count, 0, 0, None)
        }
    }
}
