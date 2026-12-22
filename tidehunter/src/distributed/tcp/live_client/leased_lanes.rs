//! Bounded copy lanes for leased frame assembly (design note §5.1-§5.5, §8).
//!
//! The ordering thread (`value-wal-tcp`) owns every decision about a frame: its
//! members, their payload offsets, its WAL position and its submission. Only the
//! member byte copies leave that thread. One lane fills one member block in its
//! own allocation, then returns the block; the ordering thread places the
//! returned blocks, writes the headers and the frame CRC, and submits.
//!
//! Ownership: a member block is owned by exactly one thread at a time (the
//! ordering thread, one lane, or the ordering thread again after the return),
//! so no stage memory is shared and no lock or atomic guards a copy. The
//! bounded channel hand-over is the happens-before edge. A frame uses the
//! blocks that returned before it must be sealed; a lane that misses that
//! window loses nothing, because the ordering thread then encodes the frame
//! itself. The frame path therefore never waits for a lane.
//!
//! Backpressure: a lane queue holds [`LANE_JOB_DEPTH`] jobs. A full, stopped or
//! absent lane makes the ordering thread fill that member itself and count it;
//! dispatch never waits for capacity.
//!
//! Channels, each with one owner, a fixed capacity, a stated full policy and a
//! shutdown path:
//!
//! | channel | producer -> consumer | capacity | full policy | shutdown |
//! |---|---|---|---|---|
//! | `jobs[i]` | ordering thread -> lane `i` | [`LANE_JOB_DEPTH`] | `try_send`: on `Full` (or `Disconnected`) that member is copied inline and counted; the sender never blocks | the ordering thread drops every job sender, so each lane's `recv` ends |
//! | `ready` | lanes -> ordering thread | [`READY_DEPTH`] = one frame's blocks plus an abandoned assembly's | a lane blocks on `send`; the ordering thread drains it at every seal, so the queue empties | the ordering thread drops the receiver first, which makes a blocked `send` fail and end the lane |
//!
//! A lane is joined by [`LeasedLanes::shutdown`] (from the worker's exit and
//! from `Drop`); no lane outlives its owner.
//!
//! Crash state: nothing here touches the WAL. Blocks live in memory until the
//! seal copies them into the frame buffer, and the frame buffer reaches the
//! device only through the submission that follows. An assembly dropped before
//! its seal therefore leaves no byte at any WAL position (design I5).

use crate::distributed::group::{LiveFrame, live_member_block_len, member_block_crc};
use crate::distributed::tcp::TcpError;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};
#[cfg(test)]
use std::time::Instant;

/// Jobs one lane holds before the ordering thread copies inline.
pub(crate) const LANE_JOB_DEPTH: usize = 2;

/// Largest frame a lane is given. A larger frame is encoded directly on the
/// ordering thread: its members are large, so staging would double their byte
/// cost for no parallelism the frame rate can use (design §5.5 step 3).
pub(crate) const LANE_FRAME_MAX: usize = 64 * 1024;

/// Most member blocks one frame may hand out. A wider frame is encoded
/// directly, which bounds the ready channel and the block pool by one frame.
pub(crate) const LANE_MEMBERS_MAX: usize = 64;

/// Fewest members a frame needs to be staged. A single member has nothing to
/// parallelize: staging it pays a channel hand-off and a lane wake, and a seal
/// that misses the return copies the member twice.
pub(crate) const LANE_MIN_MEMBERS: usize = 2;

/// Fewest frame bytes a frame needs to be staged. Below it a member copy costs
/// less inline than one channel hand-off and one lane wake: the measured
/// 4 KiB frames (one to two 64 B-4 KiB members) stage nothing, and a lane only
/// gets a frame whose byte copy pays for the parallelism.
pub(crate) const LANE_MIN_BYTES: usize = 16 * 1024;

/// Upper bound on copy lanes per owner (design §5.2).
const MAX_LANES: usize = 4;

/// Ready-channel capacity: one frame's blocks plus an abandoned assembly's.
const READY_DEPTH: usize = LANE_MEMBERS_MAX + LANE_JOB_DEPTH * MAX_LANES;

/// Lanes per owner: one per four available cores, bounded by [`MAX_LANES`] and
/// never zero.
fn lane_count() -> usize {
    std::thread::available_parallelism().map_or(1, |cores| (cores.get() / 4).clamp(1, MAX_LANES))
}

// The member header is one 4-byte length and one 4-byte CRC; the frame header
// constant names the same eight bytes, and `fill_block` splits the block there.
const _: () = assert!(crate::distributed::group::FRAME_HEADER_LEN == 8);

/// One member copy: its stage generation, its member index, its destination
/// payload offset and the block it fills.
struct LaneJob {
    stage: u32,
    member: u16,
    /// Sized `live_member_block_len(batch)` by the dispatcher; the header, the
    /// encoding and its zero padding.
    block: Vec<u8>,
    encoded: minibytes::Bytes,
    encoded_crc: Option<u32>,
}

/// One filled block on its way back to the ordering thread.
struct LaneDone {
    stage: u32,
    member: u16,
    block: Vec<u8>,
}

struct Lane {
    jobs: SyncSender<LaneJob>,
    handle: std::thread::JoinHandle<()>,
}

/// The member copies of one frame.
///
/// `Direct` is a frame the lanes do not serve: the ordering thread encodes it
/// whole with [`LiveFrame::encode_into`], so every member copy stays on that
/// thread and is counted as inline. `Lanes` starts with one `None` per member
/// and resolves each through [`LeasedLanes::seal`]; an inline copy resolves its
/// member immediately.
pub(crate) struct FrameAssembly {
    stage: u32,
    blocks: Vec<Option<Vec<u8>>>,
    pending: usize,
    lane_jobs: u64,
    inline_jobs: u64,
    lane: bool,
    /// Whether the last seal placed the lane blocks instead of encoding the
    /// frame inline. Test-observable proof that the placement path ran.
    #[cfg(test)]
    used_blocks: bool,
}

impl FrameAssembly {
    fn direct(members: usize) -> Self {
        Self {
            stage: 0,
            blocks: Vec::new(),
            pending: 0,
            lane_jobs: 0,
            // Every member of a directly encoded frame is copied by the
            // ordering thread, whether no pool was running or the frame was
            // too large to stage.
            inline_jobs: u64::try_from(members).unwrap_or(u64::MAX),
            lane: false,
            #[cfg(test)]
            used_blocks: false,
        }
    }

    /// Whether the frame was handed to lanes at all.
    #[cfg(test)]
    pub(crate) fn is_lane(&self) -> bool {
        self.lane
    }

    /// Members a lane copied for this frame.
    pub(crate) fn lane_jobs(&self) -> u64 {
        self.lane_jobs
    }

    /// Members the ordering thread copied itself: the lane was full, stopped or
    /// absent, the frame was not staged, or the lane did not return the block
    /// before the seal.
    pub(crate) fn inline_jobs(&self) -> u64 {
        self.inline_jobs
    }

    /// Whether the last seal placed the lane blocks. A test that waits for the
    /// blocks uses this to prove the block-placement path ran, not the
    /// byte-identical inline fallback.
    #[cfg(test)]
    pub(crate) fn used_blocks(&self) -> bool {
        self.used_blocks
    }
}

/// The owner's bounded copy lanes.
///
/// The ordering thread calls [`Self::dispatch`], then does its own per-frame
/// work (receipts, prefix, position) while the copies run, then calls
/// [`Self::seal`] once. The seal takes the blocks that already returned and,
/// when any is missing, encodes the frame on the ordering thread instead: a
/// copy lane is an opportunity, never a wait the frame pays for. A client
/// without a started pool (thread creation failed, or a direct client that never
/// submitted) copies inline, so the frame path never depends on a lane
/// existing.
#[derive(Default)]
pub(crate) struct LeasedLanes {
    lanes: Vec<Lane>,
    /// `None` while no pool runs; the lanes' senders fail after it drops, which
    /// is how a shutdown unblocks a lane parked on a full ready channel.
    ready: Option<Receiver<LaneDone>>,
    next_lane: usize,
    /// Generation of the next assembly. A done message of another generation
    /// belongs to an abandoned assembly and is recycled, never matched.
    stage: u32,
    /// Reusable member blocks, in no order. Bounded by one frame's members.
    blocks: Vec<Vec<u8>>,
}

impl LeasedLanes {
    /// Whether a copy pool is running.
    pub(crate) fn started(&self) -> bool {
        !self.lanes.is_empty()
    }

    /// Start the pool once. A thread that cannot be spawned is skipped, and a
    /// pool with no lane at all leaves every member copy inline.
    pub(crate) fn ensure_started(&mut self, owner: u32) {
        if self.started() {
            return;
        }
        self.start(owner, lane_count());
    }

    /// Start an existing empty pool with exactly `count` lanes. The production
    /// path uses [`Self::ensure_started`]; the size is separate so a test can
    /// pin the pool and reach a full or absent lane deterministically.
    fn start(&mut self, owner: u32, count: usize) {
        let count = count.min(MAX_LANES);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(READY_DEPTH);
        let mut lanes = Vec::with_capacity(count);
        for index in 0..count {
            let (jobs_tx, jobs_rx) = std::sync::mpsc::sync_channel(LANE_JOB_DEPTH);
            let ready = ready_tx.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("value-wal-copy-{owner}-{index}"))
                .spawn(move || lane_loop(jobs_rx, ready));
            match spawned {
                Ok(handle) => lanes.push(Lane {
                    jobs: jobs_tx,
                    handle,
                }),
                // The pool keeps the lanes that did start, and `started()` is
                // false when none did, so the frame path falls back to inline.
                Err(_) => break,
            }
        }
        drop(ready_tx);
        if lanes.is_empty() {
            return;
        }
        self.ready = Some(ready_rx);
        self.lanes = lanes;
    }

    /// Close the job channels and join every lane. Bounded: a lane finishes at
    /// most the one copy it owns, then its closed channel ends the loop.
    pub(crate) fn shutdown(&mut self) {
        // Closing the receive side first unblocks a lane parked on a full ready
        // channel, so the join below cannot wait for a consumer that is gone.
        self.ready = None;
        let lanes = std::mem::take(&mut self.lanes);
        let mut handles = Vec::with_capacity(lanes.len());
        for lane in lanes {
            drop(lane.jobs);
            handles.push(lane.handle);
        }
        for handle in handles {
            let _ = handle.join();
        }
    }

    /// Hand one copy job per member to a lane. Members whose lane is full, gone
    /// or absent are copied here, so this never waits for capacity.
    pub(crate) fn dispatch(&mut self, group: &LiveFrame) -> FrameAssembly {
        let members = group.batches().len();
        if !self.started()
            || !(LANE_MIN_MEMBERS..=LANE_MEMBERS_MAX).contains(&members)
            || group.len() < LANE_MIN_BYTES
            || group.len() > LANE_FRAME_MAX
        {
            return FrameAssembly::direct(members);
        }
        self.stage = self.stage.wrapping_add(1);
        let stage = self.stage;
        let mut assembly = FrameAssembly {
            stage,
            blocks: vec![None; members],
            pending: 0,
            lane_jobs: 0,
            inline_jobs: 0,
            lane: true,
            #[cfg(test)]
            used_blocks: false,
        };
        let lanes = self.lanes.len();
        for (index, batch) in group.batches().iter().enumerate() {
            let block = self.take_block(live_member_block_len(batch));
            let lane = self.next_lane % lanes;
            self.next_lane = (self.next_lane + 1) % lanes;
            // `members <= LANE_MEMBERS_MAX` (64) was checked above.
            let job = LaneJob {
                stage,
                member: index as u16,
                block,
                encoded: batch.encoded().clone(),
                encoded_crc: batch.encoded_crc(),
            };
            match self.lanes[lane].jobs.try_send(job) {
                Ok(()) => {
                    assembly.pending += 1;
                    assembly.lane_jobs += 1;
                }
                Err(TrySendError::Full(job)) | Err(TrySendError::Disconnected(job)) => {
                    assembly.blocks[index] =
                        Some(fill_block(job.block, &job.encoded, job.encoded_crc));
                    assembly.inline_jobs += 1;
                }
            }
        }
        assembly
    }

    /// Place the member blocks in `frame` when every one of them already
    /// returned, then finish the headers and the frame CRC. If the lanes have
    /// not finished by now, the ordering thread encodes the whole frame itself
    /// instead: a copy lane is an opportunity, never a wait the frame pays for.
    ///
    /// Byte-identical to [`LiveFrame::encode_into`] on both paths.
    ///
    /// The blocks stay in `assembly`: a resumed submission seals the same frame
    /// again into a fresh queue buffer, and it must still see the member bytes.
    /// [`Self::release`] recycles them once an attempt is accepted.
    pub(crate) fn seal(
        &mut self,
        group: &LiveFrame,
        assembly: &mut FrameAssembly,
        frame: &mut [u8],
    ) -> Result<(), TcpError> {
        if !assembly.lane {
            return group.encode_into(frame).map_err(TcpError::component);
        }
        self.drain_returned(assembly);
        if assembly.pending != 0 || assembly.blocks.iter().any(Option::is_none) {
            // A lane that missed this frame's turn: encode here, and let its
            // late block be recycled by a later seal.
            return group.encode_into(frame).map_err(TcpError::component);
        }
        #[cfg(test)]
        {
            assembly.used_blocks = true;
        }
        let mut offset = crate::distributed::group::GROUP_HEADER_LEN;
        for block in assembly.blocks.iter().flatten() {
            let end = offset + block.len();
            let dst = frame
                .get_mut(
                    crate::distributed::group::FRAME_HEADER_LEN + offset
                        ..crate::distributed::group::FRAME_HEADER_LEN + end,
                )
                .ok_or_else(|| TcpError::new("leased copy block exceeds its frame"))?;
            dst.copy_from_slice(block);
            offset = end;
        }
        group.seal_prefilled(frame).map_err(TcpError::component)
    }

    /// Return a sealed assembly's blocks to the pool. Call only after the frame
    /// that copied them reached the queue: a retry before that seal needs the
    /// blocks.
    pub(crate) fn release(&mut self, assembly: &mut FrameAssembly) {
        for block in std::mem::take(&mut assembly.blocks).into_iter().flatten() {
            self.recycle(block);
        }
    }

    /// Take every block that already returned, without waiting. A message of
    /// another generation belongs to an assembly that was never sealed; its
    /// block is recycled.
    fn drain_returned(&mut self, assembly: &mut FrameAssembly) {
        loop {
            let Some(ready) = self.ready.as_ref() else {
                return;
            };
            match ready.try_recv() {
                Ok(done) => {
                    if done.stage != assembly.stage {
                        self.recycle(done.block);
                        continue;
                    }
                    let Some(slot) = assembly.blocks.get_mut(usize::from(done.member)) else {
                        // A lane only ever names a member it was dispatched;
                        // keep the frame sealable by ignoring the block.
                        debug_assert!(false, "leased copy lane named an unknown member");
                        self.recycle(done.block);
                        continue;
                    };
                    if slot.replace(done.block).is_some() {
                        debug_assert!(false, "leased copy lane returned a member twice");
                        continue;
                    }
                    assembly.pending = assembly.pending.saturating_sub(1);
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => return,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    // Every lane is gone, so no block is coming. The frame falls
                    // back to an inline encode; a later dispatch restarts the
                    // pool through `ensure_started`. A lane leaves this state
                    // only by panicking, and joining it here keeps every spawned
                    // handle joined (CON-10).
                    self.ready = None;
                    for lane in std::mem::take(&mut self.lanes) {
                        let _ = lane.handle.join();
                    }
                    return;
                }
            }
        }
    }

    /// Wait for every outstanding block of `assembly`, bounded by `deadline`.
    /// Test and measurement only: the frame path is opportunistic and never
    /// waits, but a test that pins the lane-placement path needs the blocks
    /// present before the seal.
    #[cfg(test)]
    pub(super) fn collect(
        &mut self,
        assembly: &mut FrameAssembly,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        while assembly.pending > 0 {
            let Some(ready) = self.ready.as_ref() else {
                return Err(TcpError::new("leased copy lanes are not running"));
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(TcpError::new("leased copy lane timed out"));
            }
            match ready.recv_timeout(remaining) {
                Ok(done) => {
                    if done.stage != assembly.stage {
                        self.recycle(done.block);
                        continue;
                    }
                    let member = usize::from(done.member);
                    let slot = assembly
                        .blocks
                        .get_mut(member)
                        .ok_or_else(|| TcpError::new("leased copy lane named an unknown member"))?;
                    if slot.replace(done.block).is_some() {
                        return Err(TcpError::new("leased copy lane returned a member twice"));
                    }
                    assembly.pending -= 1;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    return Err(TcpError::new("leased copy lane timed out"));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(TcpError::new("leased copy lanes stopped"));
                }
            }
        }
        Ok(())
    }

    fn take_block(&mut self, len: usize) -> Vec<u8> {
        if let Some(position) = self.blocks.iter().position(|block| block.len() == len) {
            return self.blocks.swap_remove(position);
        }
        vec![0; len]
    }

    fn recycle(&mut self, block: Vec<u8>) {
        if self.blocks.len() < LANE_MEMBERS_MAX && block.len() <= LANE_FRAME_MAX {
            self.blocks.push(block);
        }
    }
}

impl Drop for LeasedLanes {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Fill one member block: its 4-byte length, its CRC and its encoding, then
/// zero its padding. Runs on a lane, or inline when the lane could not take it.
fn fill_block(mut block: Vec<u8>, encoded: &[u8], carried_crc: Option<u32>) -> Vec<u8> {
    let (header, body) = block.split_at_mut(crate::distributed::group::FRAME_HEADER_LEN);
    header[..4].copy_from_slice(&(encoded.len() as u32).to_be_bytes());
    header[4..].copy_from_slice(&member_block_crc(encoded, carried_crc).to_be_bytes());
    body[..encoded.len()].copy_from_slice(encoded);
    body[encoded.len()..].fill(0);
    block
}

#[cfg(test)]
impl LeasedLanes {
    /// Fixed-size pool for the copy-lane tests.
    pub(super) fn start_with(&mut self, owner: u32, lanes: usize) {
        self.start(owner, lanes);
    }
}

fn lane_loop(jobs: Receiver<LaneJob>, ready: SyncSender<LaneDone>) {
    while let Ok(job) = jobs.recv() {
        let block = fill_block(job.block, &job.encoded, job.encoded_crc);
        if ready
            .send(LaneDone {
                stage: job.stage,
                member: job.member,
                block,
            })
            .is_err()
        {
            // The ordering thread dropped its receiver: it will never seal,
            // so the pool is closed.
            break;
        }
    }
}

#[cfg(test)]
mod tests;
