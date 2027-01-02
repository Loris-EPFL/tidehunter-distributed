//! The points where a test, or the ordinary-file fixture of an external
//! harness, steers an open or a write worker. Outside tests every type here is
//! empty and every function does nothing, except what `test-utils` selects.

use super::super::tcp::Client;

#[cfg(not(test))]
mod disabled;
#[cfg(test)]
mod enabled;

#[cfg(not(test))]
pub(super) use disabled::*;
#[cfg(test)]
pub(super) use enabled::*;

/// Whether the clients of an open use ordinary-file live I/O instead of the
/// NVMe-oF route. Only tests and `test-utils` select it.
#[derive(Clone, Copy, Default)]
pub(super) struct LiveFixture {
    /// `Some(buffered)` selects the fixture.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) buffered: Option<bool>,
}

impl LiveFixture {
    /// Selects the fixture on `client`, before any of its live I/O.
    #[cfg_attr(not(any(test, feature = "test-utils")), expect(unused_variables))]
    pub(super) fn select(self, client: &mut Client) {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(buffered) = self.buffered {
            client.bench_local_live_fixture(buffered);
        }
    }
}
