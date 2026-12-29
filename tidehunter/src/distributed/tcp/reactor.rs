//! Protocol sessions. One thread owns each connection and drives it with bounded
//! nonblocking turns: it never waits on disk (control work runs on the control
//! workers) and an idle session parks on readiness, never on a periodic sleep.
//! Request IDs name live slots, not durability. The bounded, two-stage progress
//! follows eRPC (Kalia et al., NSDI '19) and ReFlex (Klimovic et al., ASPLOS
//! '17); no code is copied.
use super::*;
use std::collections::{HashMap, VecDeque};
use std::net::Shutdown;
use std::sync::mpsc;

mod client;
mod hooks;
mod host_session;
mod replay_page;
pub(super) mod reply;
mod serve;
mod session;
#[cfg(test)]
mod tests;
mod wait;

pub(super) use client::ClientState;
use hooks::LongPoll;
pub(crate) use host_session::HostClient;
pub(super) use host_session::serve_host_session;
pub(super) use reply::Envelope;
use reply::{
    flush_responses, queue_response, request_charge, request_kind_code, request_kind_name,
    retire_responses,
};
use serve::{ServerPending, revalidate_client_peer};
pub(super) use serve::{WorkCompletion, serve_session};
pub(super) use session::Session;
use wait::IdleWait;

pub(super) const TLS_BUFFER_BYTES: usize = 256 * 1024;
pub(super) const SESSION_REQUESTS: usize = 32;
pub(super) const SESSION_BYTES: usize = 256 * 1024 * 1024;
const PROGRESS_BYTES: usize = 64 * 1024;
/// Largest output buffer a session keeps for its next reply.
const SPARE_OUTPUT_BYTES: usize = 1024 * 1024;

/// Pause between two sweeps of one network owner: yield after a sweep that made
/// no progress.
pub(super) fn poll_pause(progressed: bool) {
    if !progressed {
        thread::yield_now();
    }
}
