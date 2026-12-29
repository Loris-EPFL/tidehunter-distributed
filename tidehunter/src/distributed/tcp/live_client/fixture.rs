//! Local-file stand-in for an owner's namespace, for tests and `test-utils`.

static BENCH_LOCAL_BUFFERED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(super) fn bench_open_local_file(
    path: &std::path::Path,
    bytes: u64,
    block_size: u32,
    access: crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess,
) -> std::io::Result<crate::distributed::nvmeof::live_namespace::LiveNamespace> {
    use crate::distributed::nvmeof::live_namespace::LiveNamespace;
    // Relaxed: the serial ignored benchmark sets this before creating any queue.
    if BENCH_LOCAL_BUFFERED.load(std::sync::atomic::Ordering::Relaxed) {
        LiveNamespace::open_local_file_buffered(path, bytes, block_size, access)
    } else {
        LiveNamespace::open_local_file(path, bytes, block_size, access)
    }
}

impl crate::distributed::tcp::Client {
    pub(crate) fn bench_local_live_fixture(&mut self, buffered: bool) {
        self.live_write_local_fixture = true;
        // Relaxed: fixture selection precedes queue creation in serial tests.
        BENCH_LOCAL_BUFFERED.store(buffered, std::sync::atomic::Ordering::Relaxed);
    }
}
