//! Framing, output budget and optional TLS state of one connection. One thread
//! owns a session and drives it with nonblocking turns.

use super::*;

pub(super) const OUTPUT_FRAME_BUDGET: usize = 4;
const OUTPUT_TLS_WRITE_BUDGET: usize = 8;

pub(super) struct Output {
    pub(super) id: u64,
    pub(super) bytes: Vec<u8>,
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) retained_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct OutputBudget {
    pub(super) plaintext: usize,
    pub(super) tls_writes: usize,
    pub(super) frames: usize,
}

impl OutputBudget {
    pub(super) fn reset(&mut self) {
        self.plaintext = PROGRESS_BYTES;
        self.tls_writes = OUTPUT_TLS_WRITE_BUDGET;
        self.frames = OUTPUT_FRAME_BUDGET;
    }
}

/// Framing and optional TLS state have one mutable owner.
pub(in crate::distributed::tcp) struct Session {
    pub(super) conn: Option<rustls::Connection>,
    pub(in crate::distributed::tcp) sock: DeadlineIo,
    /// The front frame is the one being written.
    pub(super) output: VecDeque<Output>,
    pub(super) output_budget: OutputBudget,
    pub(super) closed: bool,
    pub(super) output_bytes: usize,
    pub(super) spare_output: Vec<u8>,
    pub(super) header: [u8; 4],
    pub(super) header_used: usize,
    pub(super) input: Vec<u8>,
    pub(super) input_used: usize,
    pub(super) input_len: usize,
    pub(super) input_started: Option<Instant>,
    pub(super) plaintext_pending: usize,
    pub(super) peer_closed: bool,
}
impl Session {
    /// One owner for every constructor so the transports cannot drift apart.
    pub(super) fn from_parts(
        conn: Option<rustls::Connection>,
        sock: DeadlineIo,
        plaintext_pending: usize,
        peer_closed: bool,
    ) -> Self {
        Self {
            conn,
            sock,
            output: VecDeque::new(),
            output_budget: OutputBudget {
                plaintext: PROGRESS_BYTES,
                tls_writes: OUTPUT_TLS_WRITE_BUDGET,
                frames: OUTPUT_FRAME_BUDGET,
            },
            closed: false,
            output_bytes: 0,
            header: [0; 4],
            header_used: 0,
            input: Vec::new(),
            input_used: 0,
            input_len: 0,
            input_started: None,
            plaintext_pending,
            peer_closed,
            spare_output: Vec::new(),
        }
    }
    pub(in crate::distributed::tcp) fn new(
        mut conn: rustls::Connection,
        sock: DeadlineIo,
    ) -> Result<Self, TcpError> {
        sock.socket.set_nonblocking(true)?;
        let tls_state = conn.process_new_packets().map_err(TcpError::component)?;
        Ok(Self::from_parts(
            Some(conn),
            sock,
            tls_state.plaintext_bytes_to_read(),
            tls_state.peer_has_closed(),
        ))
    }
    /// Trusted-network TCP: frames cross the socket with no TLS.
    pub(in crate::distributed::tcp) fn new_plain(sock: DeadlineIo) -> Result<Self, TcpError> {
        sock.socket.set_nonblocking(true)?;
        Ok(Self::from_parts(None, sock, 0, false))
    }
    pub(super) fn queue<T: Serialize>(
        &mut self,
        id: u64,
        body: &T,
        limit: usize,
    ) -> Result<(), TcpError> {
        let size = self.queue_size(id, body, limit)?;
        self.queue_inner(id, body, limit, size).map(|_| ())
    }

    /// Queues one frame of `size` bytes, which [`Self::queue_size`] returned
    /// for the same `id`, `body` and `limit`.
    pub(super) fn queue_sized<T: Serialize>(
        &mut self,
        id: u64,
        body: &T,
        limit: usize,
        size: usize,
    ) -> Result<(), TcpError> {
        self.queue_inner(id, body, limit, size).map(|_| ())
    }

    pub(super) fn queue_response(
        &mut self,
        id: u64,
        response: Response,
        limit: usize,
    ) -> Result<(), TcpError> {
        self.queue(id, &response, limit)
    }
    pub(super) fn queue_size<T: Serialize>(
        &self,
        id: u64,
        body: &T,
        limit: usize,
    ) -> Result<usize, TcpError> {
        if self.closed {
            return Err(TcpError::new("session is closed"));
        }
        let message = Envelope {
            protocol: PROTOCOL,
            id,
            body,
        };
        let size = wire_codec(limit)
            .serialized_size(&message)
            .map_err(TcpError::component)? as usize;
        if size == 0 || size > limit {
            return Err(TcpError::new("frame length exceeds limit"));
        }
        Ok(size)
    }
    /// Whether `retained` more bytes of frame allocation fit the session budget.
    /// Every admission uses this one rule, against allocation capacity and never
    /// against logical length, so `output_bytes` cannot pass `SESSION_BYTES`.
    pub(super) fn output_fits(&self, retained: usize) -> bool {
        retained <= SESSION_BYTES.saturating_sub(self.output_bytes)
    }
    pub(super) fn can_queue(&self, size: usize) -> bool {
        self.output.len() < SESSION_REQUESTS
            && self.output_fits(self.spare_output.capacity().max(size.saturating_add(4)))
    }
    /// Queues one frame and returns its length, for the encode statistics.
    pub(super) fn queue_inner<T: Serialize>(
        &mut self,
        id: u64,
        body: &T,
        limit: usize,
        size: usize,
    ) -> Result<usize, TcpError> {
        if self.closed {
            return Err(TcpError::new("session is closed"));
        }
        let message = Envelope {
            protocol: PROTOCOL,
            id,
            body,
        };
        let retained = self.spare_output.capacity().max(size + 4);
        if self.output.len() == SESSION_REQUESTS || !self.output_fits(retained) {
            return Err(TcpError::new("session output credit exceeded"));
        }
        let mut bytes = std::mem::take(&mut self.spare_output);
        encode_sized_frame_into(&message, limit, size, &mut bytes)?;
        let len = bytes.len();
        // The allocator may return more than the exact request that the check
        // above assumed. Charge, and re-check, the capacity actually retained;
        // an over-allocation is dropped here, before it joins the queue.
        let retained = bytes.capacity();
        if !self.output_fits(retained) {
            return Err(TcpError::new("session output credit exceeded"));
        }
        self.output_bytes += retained;
        self.output.push_back(Output {
            id,
            bytes,
            len,
            retained_bytes: retained,
            offset: 0,
        });
        Ok(len)
    }
    /// Tells a TCP peer why this side ends the session before `abort` closes it:
    /// one unsolicited `Response::Error` frame with ID 0. Best effort and never
    /// blocking: if the frame does not fit the output credit or the socket buffer
    /// is full, the peer sees only the close.
    pub(super) fn send_close_notice(&mut self, message: &str, limit: usize) {
        if self.closed {
            return;
        }
        let notice = Response::Error(message.into());
        let Ok(size) = self.queue_size(0, &notice, limit) else {
            return;
        };
        if !self.can_queue(size) || self.queue_sized(0, &notice, limit, size).is_err() {
            return;
        }
        // Every turn that reports progress wrote bytes or popped frames of a
        // finite queue; a turn without progress (drained or WouldBlock) ends it.
        loop {
            self.output_budget.reset();
            if !matches!(self.progress_output(), Ok(true)) {
                break;
            }
        }
    }
    /// TLS close_notify, so the peer can tell a deliberate close from a
    /// truncated connection. One nonblocking drain of rustls's buffered records;
    /// a full socket buffer drops the alert and the peer then reports a close
    /// without close_notify.
    pub(super) fn send_close_notify(&mut self) {
        if self.closed {
            return;
        }
        let Some(conn) = self.conn.as_mut() else {
            return;
        };
        conn.send_close_notify();
        while conn.wants_write() {
            match conn.write_tls(&mut NonblockingIo(&mut self.sock)) {
                Ok(written) if written != 0 => {}
                _ => break,
            }
        }
    }
    pub(super) fn abort(&mut self) {
        self.send_close_notify();
        self.closed = true;
        let _ = self.sock.socket.shutdown(Shutdown::Both);
        self.output.clear();
        self.output_bytes = 0;
        self.input.clear();
    }
    pub(super) fn write_plaintext(&mut self, budget: usize) -> Result<usize, TcpError> {
        if budget == 0 {
            return Ok(0);
        }
        let Some(output) = self.output.front_mut() else {
            return Ok(0);
        };
        if output.offset == output.bytes.len() {
            return Ok(0);
        }
        let end = output.bytes.len().min(
            output
                .offset
                .saturating_add(budget)
                .min(output.offset + PROGRESS_BYTES),
        );
        let chunk = &output.bytes[output.offset..end];
        // TLS sessions encrypt into rustls; a trusted-network TCP session has no
        // connection and hands the same plaintext frame bytes to the socket.
        let result = match self.conn.as_mut() {
            Some(conn) => conn.writer().write(chunk),
            None => NonblockingIo(&mut self.sock).write(chunk),
        };
        match result {
            Ok(n) => {
                output.offset += n;
                Ok(n)
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Err(e) => Err(e.into()),
        }
    }
    pub(super) fn wants_tls_write(&self) -> bool {
        self.conn.as_ref().is_some_and(|conn| conn.wants_write())
    }
    /// One bounded output turn, without an empty transport read.
    /// A newly ready reply can use this turn immediately in its dispatch sweep.
    pub(super) fn progress_output(&mut self) -> Result<bool, TcpError> {
        if self.closed {
            return Err(TcpError::new("session is closed"));
        }
        let mut changed = false;
        loop {
            if self.output_budget.frames == 0 {
                break;
            }
            let plaintext = self.write_plaintext(self.output_budget.plaintext)?;
            self.output_budget.plaintext -= plaintext;
            changed |= plaintext != 0;

            let mut transport_progress = false;
            let mut transport_blocked = false;
            if let Some(conn) = self.conn.as_mut()
                && conn.wants_write()
                && self.output_budget.tls_writes != 0
            {
                self.output_budget.tls_writes -= 1;
                let result = conn.write_tls(&mut NonblockingIo(&mut self.sock));
                match result {
                    Ok(n) => {
                        transport_progress = n != 0;
                        transport_blocked = n == 0;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        transport_blocked = true;
                    }
                    Err(e) => return Err(e.into()),
                }
                changed |= transport_progress;
            }
            let finished = self.finish_output();
            changed |= finished;
            self.output_budget.frames -= usize::from(finished);
            if transport_blocked {
                break;
            }

            if plaintext == 0 && !transport_progress && !finished {
                break;
            }
            if self.output_budget.plaintext == 0
                || self.output_budget.tls_writes == 0 && self.wants_tls_write()
                || self.output_budget.frames == 0
            {
                break;
            }
        }
        Ok(changed)
    }
    pub(super) fn progress(&mut self) -> Result<bool, TcpError> {
        if self.closed {
            return Err(TcpError::new("session is closed"));
        }
        self.output_budget.reset();
        let mut changed = self.progress_output()?;
        if self.conn.as_ref().is_some_and(|conn| conn.wants_read())
            && self.plaintext_pending == 0
            && !self.peer_closed
        {
            let conn = self
                .conn
                .as_mut()
                .ok_or_else(|| TcpError::new("TLS session lost its rustls connection"))?;
            match conn.read_tls(&mut NonblockingIo(&mut self.sock)) {
                Ok(0) => {
                    return Err(TcpError::new(
                        "TLS session truncated: peer closed the connection without close_notify",
                    ));
                }
                Ok(_) => {
                    let state = conn.process_new_packets().map_err(TcpError::component)?;
                    self.plaintext_pending = state.plaintext_bytes_to_read();
                    self.peer_closed = state.peer_has_closed();
                    self.input_started.get_or_insert_with(Instant::now);
                    changed = true;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(changed)
    }
    /// Pops the front frame once the socket accepted all of it. Returns whether
    /// a frame was popped.
    pub(super) fn finish_output(&mut self) -> bool {
        // The active frame's pending TLS ciphertext blocks the next plaintext
        // frame here.
        if self.wants_tls_write()
            || self
                .output
                .front()
                .is_none_or(|output| output.offset != output.len)
        {
            return false;
        }
        let Some(output) = self.output.pop_front() else {
            return false;
        };
        self.output_bytes -= output.retained_bytes;
        if output.bytes.capacity() <= SPARE_OUTPUT_BYTES
            && output.bytes.capacity() > self.spare_output.capacity()
        {
            self.spare_output = output.bytes;
            self.spare_output.clear();
        }
        true
    }
    pub(super) fn read_transport(
        conn: &mut Option<rustls::Connection>,
        sock: &mut DeadlineIo,
        bytes: &mut [u8],
    ) -> io::Result<usize> {
        if let Some(conn) = conn {
            return conn.reader().read(bytes);
        }
        // Trusted-network TCP: the nonblocking socket is the plaintext transport.
        NonblockingIo(sock).read(bytes)
    }
    pub(super) fn recycle_input(&mut self, bytes: Vec<u8>) {
        if bytes.capacity() <= 1024 * 1024 {
            self.input = bytes;
        }
    }
    pub(super) fn consume_plaintext(&mut self, bytes: usize) -> Result<(), TcpError> {
        self.plaintext_pending = self
            .plaintext_pending
            .checked_sub(bytes)
            .ok_or_else(|| TcpError::new("rustls plaintext readiness underflow"))?;
        Ok(())
    }
    /// The peer ended the session at a frame boundary: TLS close_notify with all
    /// plaintext consumed, or plain-TCP EOF. No request or reply was cut short.
    pub(super) fn peer_finished(&self) -> bool {
        self.peer_closed
            && self.plaintext_pending == 0
            && self.header_used == 0
            && self.input_used == 0
    }
    pub(super) fn peer_close_error(&self) -> TcpError {
        TcpError::new(match (self.peer_finished(), self.conn.is_some()) {
            (true, true) => "peer closed the session (TLS close_notify)",
            (true, false) => "peer closed the connection",
            (false, _) => "truncated transport frame: peer closed the session inside a frame",
        })
    }
    pub(super) fn receive(&mut self, limit: usize) -> Result<Option<(Vec<u8>, usize)>, TcpError> {
        if self.conn.is_some() && self.plaintext_pending == 0 {
            return if self.peer_closed {
                Err(self.peer_close_error())
            } else {
                Ok(None)
            };
        }
        if self.header_used < 4 {
            let result = Self::read_transport(
                &mut self.conn,
                &mut self.sock,
                &mut self.header[self.header_used..],
            );
            match result {
                // Plain TCP has no close_notify; EOF before a header is its clean close.
                Ok(0) if self.conn.is_none() && self.header_used == 0 => {
                    self.peer_closed = true;
                    return Err(self.peer_close_error());
                }
                Ok(0) => return Err(TcpError::new("truncated transport frame")),
                Ok(n) => {
                    if self.conn.is_some() {
                        self.consume_plaintext(n)?;
                    }
                    self.input_started.get_or_insert_with(Instant::now);
                    self.header_used += n;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) => return Err(e.into()),
            }
            if self.header_used != 4 {
                return Ok(None);
            }
            let len = u32::from_be_bytes(self.header) as usize;
            if len < 12 || len > limit {
                return Err(TcpError::new("frame length exceeds limit"));
            }
            if self.input.len() < len {
                self.input.resize(len, 0);
            }
            self.input_len = len;
        }
        if self.conn.is_some() && self.plaintext_pending == 0 {
            return if self.peer_closed {
                Err(self.peer_close_error())
            } else {
                Ok(None)
            };
        }
        let result = Self::read_transport(
            &mut self.conn,
            &mut self.sock,
            &mut self.input[self.input_used..self.input_len],
        );
        match result {
            Ok(0) => return Err(TcpError::new("truncated transport frame")),
            Ok(n) => {
                if self.conn.is_some() {
                    self.consume_plaintext(n)?;
                }
                self.input_used += n;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        if self.input_used != self.input_len {
            return Ok(None);
        }
        self.header_used = 0;
        self.input_used = 0;
        self.input_started = None;
        let input_len = std::mem::replace(&mut self.input_len, 0);
        // Keep the full initialized length when recycling this Vec. Subsequent
        // smaller frames overwrite only their logical range without truncate /
        // resize zero-filling; consumers must decode only the reported length.
        let frame = std::mem::take(&mut self.input);
        Ok(Some((frame, input_len)))
    }
    pub(super) fn output_pending(&self, id: u64) -> bool {
        self.output.iter().any(|output| output.id == id)
    }
    pub(super) fn partial_expired(&self, now: Instant, timeout: Duration) -> bool {
        self.input_started
            .is_some_and(|began| now.duration_since(began) >= timeout)
    }
    pub(super) fn decode<T: serde::de::DeserializeOwned>(
        &mut self,
        frame: &[u8],
        limit: usize,
    ) -> Result<T, TcpError> {
        wire_codec(limit)
            .deserialize(frame)
            .map_err(TcpError::component)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // A session dropped without `abort` (a client going away) still ends its
        // TLS stream deliberately; after `abort` this is a no-op.
        self.send_close_notify();
    }
}

/// No complete_io/StreamOwned operation is used after bootstrap: rustls must
/// return partial progress instead of waiting for the rest of a TLS record.
pub(super) struct NonblockingIo<'a>(pub(super) &'a mut DeadlineIo);
impl Read for NonblockingIo<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let length = bytes.len().min(PROGRESS_BYTES);
        self.0.socket.read(&mut bytes[..length])
    }
}
impl Write for NonblockingIo<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_vectored(&[io::IoSlice::new(bytes)])
    }
    fn write_vectored(&mut self, bytes: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.0.socket.write_vectored(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
