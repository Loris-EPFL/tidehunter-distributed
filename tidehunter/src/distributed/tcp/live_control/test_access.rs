//! What tests reach inside the live control client and its archive map.

use super::*;

impl ClientLiveArchive {
    /// A map of `shards` and their `entries`, without an owner that serves it.
    pub(crate) fn for_test(
        epoch: u64,
        shards: Vec<LiveArchiveShard>,
        entries: Vec<LiveArchiveEntry>,
    ) -> Self {
        Self {
            epoch,
            map_revision: 1,
            shards: shards.into_iter().map(|s| (s.shard, s)).collect(),
            entries: entries
                .into_iter()
                .map(|e| ((e.generation, e.file_index), e))
                .collect(),
            pages: 1,
        }
    }

    pub(crate) fn page_count(&self) -> usize {
        self.pages
    }

    pub(crate) fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }
}

impl Client {
    pub(crate) fn live_config_for_test(&self) -> Option<LiveClientConfig> {
        self.live_config.clone()
    }

    /// Point the authenticated route at another endpoint, so a test exercises a
    /// refused replacement without building a second owner. The session itself
    /// is unchanged; mark it broken first.
    pub(crate) fn rebind_endpoint_for_test(&mut self, endpoint: &str) {
        self.route.endpoint = endpoint.to_owned();
    }
}
