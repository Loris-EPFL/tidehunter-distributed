//! Blocking frame helpers for tests that speak the wire protocol directly.

use super::super::*;
use std::io::{Read, Write};

pub(in crate::distributed::tcp) fn read_frame<T: serde::de::DeserializeOwned>(
    stream: &mut impl Read,
    limit: usize,
) -> Result<T, TcpError> {
    let bytes = read_frame_bytes(stream, limit)?;
    wire_codec(limit)
        .deserialize(&bytes)
        .map_err(TcpError::component)
}

pub(in crate::distributed::tcp) fn read_frame_bytes(
    stream: &mut impl Read,
    limit: usize,
) -> Result<Vec<u8>, TcpError> {
    let mut bytes = Vec::new();
    read_frame_into(stream, limit, &mut bytes)?;
    Ok(bytes)
}

pub(in crate::distributed::tcp) fn read_frame_length(
    stream: &mut impl Read,
    limit: usize,
) -> Result<usize, TcpError> {
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > limit {
        return Err(TcpError::new("frame length exceeds limit"));
    }
    Ok(len)
}

pub(in crate::distributed::tcp) fn read_frame_into(
    stream: &mut impl Read,
    limit: usize,
    bytes: &mut Vec<u8>,
) -> Result<(), TcpError> {
    let len = read_frame_length(stream, limit)?;
    bytes.resize(len, 0);
    stream.read_exact(bytes)?;
    Ok(())
}

pub(in crate::distributed::tcp) fn write_frame<T: Serialize>(
    stream: &mut impl Write,
    message: &T,
    limit: usize,
) -> Result<(), TcpError> {
    let frame = encode_frame(message, limit)?;
    stream.write_all(&frame)?;
    stream.flush()?;
    Ok(())
}

pub(in crate::distributed::tcp) fn encode_frame<T: Serialize>(
    message: &T,
    limit: usize,
) -> Result<Vec<u8>, TcpError> {
    let mut frame = Vec::new();
    encode_frame_into(message, limit, &mut frame)?;
    Ok(frame)
}

pub(in crate::distributed::tcp) fn encode_frame_into<T: Serialize>(
    message: &T,
    limit: usize,
    frame: &mut Vec<u8>,
) -> Result<(), TcpError> {
    let size = wire_codec(limit)
        .serialized_size(message)
        .map_err(TcpError::component)? as usize;
    encode_sized_frame_into(message, limit, size, frame)
}
