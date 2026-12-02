//! Process-wide CPU DMA latency request (Linux PM QoS).
//!
//! A process holds the request by keeping `/dev/cpu_dma_latency` open. It
//! writes zero as a native-endian `i32`. The kernel then keeps every CPU out of
//! the idle states that add wake latency. Closing the descriptor removes the
//! request, so the request must live exactly as long as the process: a
//! coordinator that closes one database and opens another must keep it.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Mutex, Once};

/// The kernel device that carries a CPU DMA latency request.
pub const CPU_DMA_LATENCY_PATH: &str = "/dev/cpu_dma_latency";

static LOGGED: Once = Once::new();

/// The one request of this process. It is never released, so every later open
/// of a database reuses it and no close drops it.
static PROCESS: Mutex<Option<CpuDmaLatency>> = Mutex::new(None);

/// Request zero CPU DMA latency for the rest of this process.
///
/// The first enabled startup opens the device and writes zero; every later call
/// reuses the held request. An error names the device path and keeps the kernel
/// errno, so an enabled startup never falls back silently.
pub fn hold_process_request() -> io::Result<()> {
    hold_process_request_at(Path::new(CPU_DMA_LATENCY_PATH))
}

/// The process request over an injected path. Tests use it on a temp file.
fn hold_process_request_at(path: &Path) -> io::Result<()> {
    let mut held = PROCESS.lock().unwrap_or_else(|poison| poison.into_inner());
    if held.is_some() {
        return Ok(());
    }
    *held = Some(CpuDmaLatency::request_at(path)?);
    Ok(())
}

/// A held zero CPU DMA latency request.
///
/// The request belongs to the open descriptor: the kernel drops it when the
/// descriptor closes. Production code holds it in [`PROCESS`]; tests also hold
/// it directly over an injected path.
#[derive(Debug)]
struct CpuDmaLatency {
    /// Holds the descriptor open; the request ends when it closes.
    _device: File,
}

impl CpuDmaLatency {
    fn request_at(path: &Path) -> io::Result<Self> {
        let mut device = OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|error| annotate(path, error))?;
        device
            .write_all(&0i32.to_ne_bytes())
            .map_err(|error| annotate(path, error))?;
        LOGGED.call_once(|| {
            eprintln!(
                "cpu_dma_latency: zero latency requested on {}",
                path.display()
            );
        });
        Ok(Self { _device: device })
    }
}

/// Attach the device path to an I/O error. The message keeps the path and the
/// kernel errno, so a failed startup names both.
fn annotate(path: &Path, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests;
