//! Padding for words that different threads write.

/// One value alone on its cache lines, so writers of neighbouring values do not
/// share a line. 128 bytes, because x86-64 prefetches lines in pairs.
#[derive(Debug, Default)]
#[repr(align(128))]
pub struct CacheLine<T>(pub T);

impl<T> std::ops::Deref for CacheLine<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}
