//! Live native WAL data paths over Linux NVMe-oF (kernel target, buffered
//! file backing, one permanent export subsystem per owner).

use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NvmeofTransport {
    Tcp,
    Rdma,
}
