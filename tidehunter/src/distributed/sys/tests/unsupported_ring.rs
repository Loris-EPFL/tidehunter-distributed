use super::Ring;
use std::io;

impl Ring {
    pub(crate) fn submit_first(&mut self, _count: u32) -> io::Result<usize> {
        match *self {}
    }
}
