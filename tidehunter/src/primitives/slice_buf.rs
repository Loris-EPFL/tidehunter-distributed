use bytes::Buf;
use minibytes::Bytes;

/// SliceBuf implements Buf on top of Bytes and allows to slice bytes from the buffer.
pub struct SliceBuf {
    data: Bytes,
    offset: usize,
}

impl SliceBuf {
    pub fn new(data: Bytes) -> Self {
        SliceBuf { data, offset: 0 }
    }

    /// Slices `n` bytes from the current position.
    /// Panics if fewer than `n` bytes remain.
    pub fn slice_n(&mut self, n: usize) -> Bytes {
        if self.remaining() < n {
            panic!(
                "Requested {} bytes, but only {} available",
                n,
                self.remaining()
            );
        }
        let slice = self.data.slice(self.offset..self.offset + n);
        self.offset += n;
        slice
    }
}

impl Buf for SliceBuf {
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
