#[cfg(test)]
use bytes::Buf;

/// Slice cursor implements Buf on top of slice and tracks the current offset.
#[cfg(test)]
pub struct SliceCursor<'a> {
    data: &'a [u8],
    offset: usize,
}

#[cfg(test)]
impl<'a> SliceCursor<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0 }
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    /// Slices first len bytes from current position, return the slice and advance cursor's buffer.
    pub fn take_slice(&mut self, len: usize) -> &'a [u8] {
        let end_offset = self.offset + len;
        if end_offset > self.data.len() {
            panic!(
                "SliceCursor::take_slice offset {}, requested slice {}, data.len {}",
                self.offset,
                len,
                self.data.len()
            );
        }
        let slice = &self.data[self.offset..end_offset];
        self.offset += len;
        slice
    }
}

#[cfg(test)]
impl Buf for SliceCursor<'_> {
    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.offset)
    }

    fn chunk(&self) -> &[u8] {
        &self.data[self.offset..]
    }

    fn advance(&mut self, cnt: usize) {
        self.offset = self.offset.saturating_add(cnt).min(self.data.len());
    }
}

#[cfg(test)]
mod tests;
