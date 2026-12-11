pub mod distributed;
#[cfg(feature = "rocksdb-backends")]
pub mod rocks;
pub mod tidehunter;

use minibytes::Bytes;

pub trait Storage: Sync + Send + 'static {
    fn insert(&self, k: Bytes, v: Bytes);

    fn get(&self, k: &[u8]) -> Option<Bytes>;

    fn get_lt(&self, k: &[u8], iterations: usize) -> Vec<Bytes>;

    fn exists(&self, k: &[u8]) -> bool;

    fn delete(&self, k: Bytes);

    fn name(&self) -> &'static str;
    /// Graceful end of a measured run: release the database handle and drain
    /// background work before the process exits. The default keeps the
    /// in-process backends' Drop-based shutdown.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}
