/// How the fragments of one WAL are mapped.
#[derive(Clone, Copy)]
pub(crate) struct MapPolicy {
    /// Pre-fault the pages with `MAP_POPULATE`.
    pub(crate) populate: bool,
    /// Advise `MADV_RANDOM`, so that a page fault reads the faulted page and no
    /// more. Whole frames are then copied with `pread`.
    pub(crate) random: bool,
}

impl MapPolicy {
    /// The policy of a single-node database.
    pub(crate) const NATIVE: Self = Self {
        populate: true,
        random: false,
    };
}
