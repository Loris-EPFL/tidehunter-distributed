/// Whether a `poll`-family result reports `POLLIN` on the awaited descriptor.
///
/// A timeout (`result` 0), an interrupt and an error event leave the eventfd
/// counter empty, so only `POLLIN` justifies the drain read.
pub(crate) fn poll_reported_readable(result: libc::c_int, revents: libc::c_short) -> bool {
    result > 0 && revents & libc::POLLIN != 0
}
