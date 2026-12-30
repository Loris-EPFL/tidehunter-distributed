//! The points where a test, or the ordinary-file fixture of an external
//! harness, steers an open or a write worker. Outside tests every type here is
//! empty and every function does nothing, except what `test-utils` selects.

use super::super::tcp::Client;

mod disabled;

pub(super) use disabled::*;

/// Whether the clients of an open use ordinary-file live I/O instead of the
/// NVMe-oF route. Only tests and `test-utils` select it.
#[derive(Clone, Copy, Default)]
pub(super) struct LiveFixture {}

impl LiveFixture {
    /// Selects the fixture on `client`, before any of its live I/O.
    #[cfg_attr(not(any(test, feature = "test-utils")), expect(unused_variables))]
    pub(super) fn select(self, client: &mut Client) {}
}
