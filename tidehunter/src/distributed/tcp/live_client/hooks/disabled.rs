use std::time::Duration;

use super::super::{LeasedWriter, PendingTarget};
use crate::distributed::nvmeof::live_io::LiveIo;
use crate::distributed::tcp::{AdoptProfile, Client, LiveClientConfig, LiveLeased, TcpError};

#[derive(Default)]
pub(in super::super) struct QueueHooks;

impl QueueHooks {
    #[inline]
    pub(in super::super) fn pause_drain(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    #[inline]
    pub(in super::super) fn controller_lost(&self) -> Option<bool> {
        None
    }
}

#[derive(Default)]
pub(in super::super) struct WriterHooks;

impl WriterHooks {
    #[inline]
    pub(in super::super) fn boundary(_name: &'static str) {}

    #[inline]
    pub(in super::super) fn adoption(_is_adoption: bool, _submitted: bool) {}

    #[inline]
    pub(in super::super) fn crashed(&self) -> bool {
        false
    }

    #[inline]
    pub(in super::super) fn fail_lease(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    #[inline]
    pub(in super::super) fn lose_lease_reply(
        &mut self,
        leased: LiveLeased,
    ) -> Result<LiveLeased, TcpError> {
        Ok(leased)
    }

    /// `None`: this session never learns the preleased extent.
    #[inline]
    pub(in super::super) fn keep_prelease(&mut self, leased: LiveLeased) -> Option<LiveLeased> {
        Some(leased)
    }

    #[inline]
    pub(in super::super) fn close_profile(&mut self, _close: bool, _profile: AdoptProfile) {}

    #[inline]
    pub(in super::super) fn coalesce_frames(&self) -> Option<usize> {
        None
    }

    #[inline]
    pub(in super::super) fn fail_queue_open(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    #[inline]
    pub(in super::super) fn before_write(&mut self, _io: &mut LiveIo) {}

    #[inline]
    pub(in super::super) fn override_completion(&mut self, _io: &mut LiveIo, _id: u64) {}

    #[inline]
    pub(in super::super) fn write_submitted(
        &mut self,
        _io: &mut LiveIo,
        _id: u64,
        _offset: u64,
        _len: usize,
        _skip: bool,
    ) {
    }

    #[inline]
    pub(in super::super) fn delay_write(&mut self, _config: Option<&LiveClientConfig>) {}

    #[inline]
    pub(in super::super) fn seal_withheld(&mut self, _withheld: bool) {}

    /// The frame of `len` bytes at `cursor` of a file of `segment_bytes` is
    /// about to be sealed.
    #[inline]
    pub(in super::super) fn frame_sealed(
        &mut self,
        _cursor: u64,
        _segment_bytes: u64,
        _len: usize,
    ) {
    }

    #[inline]
    pub(in super::super) fn corrupt_digest(&mut self, _digest: &mut u32) {}

    #[inline]
    pub(in super::super) fn skip_wait_spin(&self) -> bool {
        false
    }

    #[inline]
    pub(in super::super) fn move_drain_pause(&mut self, _queue: &mut QueueHooks) {}

    #[inline]
    pub(in super::super) fn wake_registered(&mut self, _registered: bool) {}

    #[inline]
    pub(in super::super) fn resume_started(&mut self) {}

    #[inline]
    pub(in super::super) fn attempt_started(&mut self, _attempt: u32) {}

    #[inline]
    pub(in super::super) fn attempt_finished(&mut self) {}

    #[inline]
    pub(in super::super) fn resume_step_done(&mut self) {}

    #[inline]
    pub(in super::super) fn before_declaration(&mut self) {}

    #[inline]
    pub(in super::super) fn fail_declaration(&mut self) -> Result<(), TcpError> {
        Ok(())
    }

    #[inline]
    pub(in super::super) fn probe_entered(&self) {}

    #[inline]
    pub(in super::super) fn before_probe(&self) {}

    #[inline]
    pub(in super::super) fn resume_target(&mut self, _target: PendingTarget) {}

    #[inline]
    pub(in super::super) fn close_in_progress(&self) {}

    #[inline]
    pub(in super::super) fn close_reprobed(&mut self) {}

    #[inline]
    pub(in super::super) fn retime_window(&self, timeout_ms: u64) -> Duration {
        Duration::from_millis(timeout_ms)
    }
}

impl LeasedWriter {
    #[inline]
    pub(in super::super) fn corrupt_adoption_token(&mut self) {}
}

impl Client {
    #[inline]
    pub(in super::super) fn select_model_fixture(&mut self) {}
}
