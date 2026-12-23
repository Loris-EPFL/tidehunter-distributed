//! Transport selection and the per-connection progress counters of the control
//! sessions.

use serde::{Deserialize, Serialize};

/// Transport selection is explicit and never downgraded: `Tcp` authenticates
/// and encrypts with mutual TLS; `TcpTrusted` is the explicit
/// trusted-network/no-TLS mode. A no-TLS mode has no confidentiality or
/// cryptographic peer authentication and is only for an isolated network;
/// WAL integrity, fencing and durability checks remain. Never compare across
/// the two security classes as an isolated network effect.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Transport {
    #[default]
    Tcp,
    /// Explicit opt-in: plain TCP. It requires empty TLS credential paths and
    /// is never a default or fallback.
    TcpTrusted,
}

impl Transport {
    /// True for the explicit trusted-network/no-TLS mode: no TLS
    /// configuration, certificate or ALPN exists.
    #[must_use]
    pub fn is_native(&self) -> bool {
        matches!(self, Self::TcpTrusted)
    }

    /// Receipt label for the transport's security class: `mutual_tls` or
    /// `trusted_network_no_tls`. Experiments must record it beside `label()`.
    #[must_use]
    pub fn security_label(&self) -> &'static str {
        if self.is_native() {
            "trusted_network_no_tls"
        } else {
            "mutual_tls"
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::TcpTrusted => "tcp-trusted",
        }
    }

    pub(super) fn alpn(&self) -> Vec<u8> {
        format!("tidehunter-{}-v{}", self.label(), super::PROTOCOL).into_bytes()
    }
}

/// Connection-local bounded progress evidence, including control traffic.
/// Counters saturate; occupancy gauges describe owned encoded output or reserved
/// reply credits, not total RSS, TLS pools, or remote durability.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct TransportProgressStats {
    /// Progress sweeps with a later queued frame held behind plaintext/TLS output
    /// not yet accepted by the socket.
    pub frame_gate_stalls: u64,
    /// Frames fully accepted by the socket.
    pub frames_submitted: u64,
    /// Current/peak count of queued frames.
    pub output_frames: u64,
    pub peak_output_frames: u64,
    /// Current/peak sum of retained encoded frame allocation capacities.
    pub output_bytes: u64,
    pub peak_output_bytes: u64,
    /// Server queued replies' request-credit reservations, including metadata and
    /// payload allowance. Not actual payload size.
    pub retained_reply_credit_bytes: u64,
    pub peak_retained_reply_credit_bytes: u64,
    /// Opt-in encoded-frame enqueue to first successful plaintext write.
    pub output_queue_ns: u64,
    pub output_queue_samples: u64,
    /// First plaintext write to all ciphertext accepted by the socket.
    /// Includes TLS work, backpressure and progress-loop residence, not peer receipt.
    pub output_submit_ns: u64,
    pub output_submit_samples: u64,
    /// Opt-in frame encoding (size pass/allocation included); bytes include header.
    pub frame_encode: super::diagnostics::WorkProfile,
    /// Decode bytes exclude the four-byte framing header.
    pub frame_decode: super::diagnostics::WorkProfile,
    /// Rustls writer includes record encryption; reader copies decrypted bytes.
    pub plaintext_write: super::diagnostics::WorkProfile,
    pub plaintext_read: super::diagnostics::WorkProfile,
    /// Allocation/zero-initialization resize call; bytes are logical buffer length.
    pub plaintext_buffer_resize: super::diagnostics::WorkProfile,
    /// These calls enclose SocketProfile I/O; do not add the nested times.
    pub tls_write: super::diagnostics::WorkProfile,
    pub tls_read: super::diagnostics::WorkProfile,
    /// Packet authentication/decryption, without the read_tls transport call.
    /// Bytes are ciphertext supplied to this successful packet-processing call,
    /// not a count of unique plaintext (records may span multiple reads).
    pub tls_process: super::diagnostics::WorkProfile,
}

impl TransportProgressStats {
    pub(crate) fn add(&mut self, other: Self) {
        macro_rules! sum {
            ($($field:ident),* $(,)?) => {$(
                self.$field = self.$field.saturating_add(other.$field);
            )*};
        }
        sum!(
            frame_gate_stalls,
            frames_submitted,
            output_frames,
            output_bytes,
            retained_reply_credit_bytes,
            output_queue_ns,
            output_queue_samples,
            output_submit_ns,
            output_submit_samples,
        );
        // Aggregated peaks are maxima of individual connections, not a sampled
        // simultaneous cluster occupancy. Current gauges above are summed.
        self.peak_output_frames = self.peak_output_frames.max(other.peak_output_frames);
        self.peak_output_bytes = self.peak_output_bytes.max(other.peak_output_bytes);
        self.peak_retained_reply_credit_bytes = self
            .peak_retained_reply_credit_bytes
            .max(other.peak_retained_reply_credit_bytes);
        self.frame_encode.add(other.frame_encode);
        self.frame_decode.add(other.frame_decode);
        self.plaintext_write.add(other.plaintext_write);
        self.plaintext_read.add(other.plaintext_read);
        self.plaintext_buffer_resize
            .add(other.plaintext_buffer_resize);
        self.tls_write.add(other.tls_write);
        self.tls_read.add(other.tls_read);
        self.tls_process.add(other.tls_process);
    }
}
