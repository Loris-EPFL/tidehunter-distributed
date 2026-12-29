//! Why a batch cannot be encoded or decoded.

use super::super::frame;
use std::fmt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodecError {
    InvalidLimits,
    InvalidOperationCount,
    TooLarge,
    Truncated,
    InvalidFormat,
    InvalidMutation,
    InvalidReference,
    /// A member's entry does not match its CRC.
    ChecksumMismatch,
    TrailingBytes,
    UnknownKeySpace(u8),
    DestroyedKeySpace(u8),
    InvalidKeyLength {
        keyspace: u8,
        actual: usize,
    },
    InvalidRouting {
        keyspace: u8,
    },
    /// A `DropCells` member shares its batch with another member.
    DropCellsNotSingleton,
    /// Malformed, noncanonical or reversed `DropCells` cells for the shape.
    InvalidDropCells {
        keyspace: u8,
    },
    /// A value reference was requested for the `DropCells` member.
    DropCellsReference,
}

/// Only the frame writer's refusal of an entry reaches the codec.
impl From<frame::FrameError> for CodecError {
    fn from(error: frame::FrameError) -> Self {
        match error {
            frame::FrameError::TooLarge => Self::TooLarge,
            _ => Self::InvalidMutation,
        }
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DropCellsNotSingleton => {
                f.write_str("DropCells must be the only member in a batch")
            }
            Self::InvalidDropCells { keyspace } => {
                write!(f, "invalid DropCells cell encoding for keyspace {keyspace}")
            }
            Self::DropCellsReference => f.write_str("DropCells does not have a value reference"),
            _ => write!(f, "invalid complete batch: {self:?}"),
        }
    }
}
impl std::error::Error for CodecError {}
