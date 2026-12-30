//! Events the decode pool reports so that tests can hold its workers. In a
//! production build the hook types are zero-sized and every method does
//! nothing; test builds replace this file with `tests/hooks.rs`.

/// Hooks of one pool.
#[derive(Default)]
pub(super) struct Hooks;

impl Hooks {
    /// The hooks that travel with one chunk to its worker.
    #[inline]
    pub(super) fn chunk(&self) -> ChunkHooks {
        ChunkHooks
    }

    /// Runs after every chunk of one batch was handed over.
    #[inline]
    pub(super) fn batch_submitted(&self) {}
}

/// Hooks of one chunk.
pub(super) struct ChunkHooks;

impl ChunkHooks {
    /// Runs before the producer blocks on a full worker queue.
    #[inline]
    pub(super) fn queue_full(&self) {}

    /// Runs when a worker took the chunk, before it decodes it.
    #[inline]
    pub(super) fn dequeued(&self) {}
}
