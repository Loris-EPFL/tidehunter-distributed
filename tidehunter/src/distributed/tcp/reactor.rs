//! Exclusive-owner protocol progress. Adapted mechanisms (not copied code):
//! eRPC §§3.1–3.2, 4.2.2, 4.3; erpc-io/eRPC at
//! de83dab3eab4a0fb19bfc4881c11d4a6b89ff17d, src/session.h and
//! src/rpc_impl/{rpc_ev_loop,rpc_resp}.cc. IDs name live slots, not durability.
//! ReFlex §§3.1/4.1: bounded two-stage progress, never disk waits on this owner.
//! HERD §4.1.1: advance ready pipeline work without waiting for another arrival.
//! Page-cache reads and bounded output progress in the same sweep;
//! cold io_uring/worker execution stays off the network owner.
//! Adaptive TCP parks only a drained owner on socket readability, never on a
//! periodic sleep.
//! Completion and reply submission stay inline; cold I/O stays asynchronous.
//! Sync durability and inventory try-locks for admission and response epoch
//! validation remain. Read admission uses atomics, per-session buffer pools,
//! and a sharded per-device credit lock.
//! https://www.usenix.org/system/files/nsdi19-kalia.pdf
//! ReFlex source: papers/parsed/ReFlex-2017.md, §§3.1 and 4.1.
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
use serve::{ServerPending, revalidate_client_peer};
pub(super) use serve::{WorkCompletion, serve_session};
pub(super) use session::Session;
use reply::{
    flush_responses, queue_response, request_charge, request_kind_code, request_kind_name,
    retire_responses,
};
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
