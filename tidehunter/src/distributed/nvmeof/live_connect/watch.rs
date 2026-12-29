use super::*;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub(super) static NAMESPACE_WATCH_DEGRADED: AtomicU64 = AtomicU64::new(0);

pub(super) static NAMESPACE_WATCH_DEGRADED_LOGGED: AtomicBool = AtomicBool::new(false);

pub(crate) fn namespace_watch_degraded_total() -> u64 {
    NAMESPACE_WATCH_DEGRADED.load(Ordering::Relaxed)
}

/// Count one resolution that entered the degraded rescan mode and log the
/// transition once per process.
pub(super) fn note_namespace_watch_degraded(reason: &str) {
    NAMESPACE_WATCH_DEGRADED.fetch_add(1, Ordering::Relaxed);
    if !NAMESPACE_WATCH_DEGRADED_LOGGED.swap(true, Ordering::AcqRel) {
        eprintln!("live namespace watch degraded to sysfs rescans: {reason}");
    }
}

/// Waits for a kernel namespace/controller uevent, bounded only by `deadline`.
pub(crate) trait NamespaceWatch {
    fn wait(&mut self, controller: &str, deadline: Instant) -> io::Result<()>;
}

/// Opens one watch for the duration of a namespace resolution.
pub(crate) type NamespaceWatchFactory =
    std::sync::Arc<dyn Fn() -> io::Result<Box<dyn NamespaceWatch>> + Send + Sync>;

/// Whether the kernel can broadcast untagged block/NVMe uevents to this
/// process. `uevent_net_init` adds a netns to `uevent_sock_list` only when
/// `sock_net(ue_sk->sk)->user_ns == &init_user_ns`, and
/// `uevent_net_broadcast_untagged` iterates that list. Membership of the
/// initial user namespace, not equality of network namespaces, decides whether
/// untagged uevents arrive; ordinary containers in their own netns still
/// receive them. The socket bind itself is checked when the watch opens.
#[cfg(target_os = "linux")]
pub(super) fn uevents_reachable() -> bool {
    static REACHABLE: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
        std::fs::read_to_string("/proc/self/uid_map")
            .ok()
            .is_some_and(|map| {
                let mut lines = map.lines().filter(|line| !line.trim().is_empty());
                let Some(line) = lines.next() else {
                    return false;
                };
                if lines.next().is_some() {
                    return false;
                }
                let mut fields = line.split_whitespace();
                matches!(
                    (
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next().and_then(|v| v.parse::<u64>().ok()),
                        fields.next(),
                    ),
                    (Some(0), Some(0), Some(count), None) if count >= u64::from(u32::MAX)
                )
            })
    });
    *REACHABLE
}

#[cfg(not(target_os = "linux"))]
pub(super) fn uevents_reachable() -> bool {
    false
}

pub(super) fn namespace_appear_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "live namespace did not appear before the deadline",
    )
}

#[cfg(target_os = "linux")]
pub(super) struct UeventWatch {
    fd: OwnedFd,
}

#[cfg(target_os = "linux")]
impl UeventWatch {
    fn open() -> io::Result<Self> {
        // SAFETY: socket has plain arguments; a negative result is checked
        // before taking ownership of the new descriptor.
        let fd = unsafe {
            libc::socket(
                libc::AF_NETLINK,
                libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                libc::NETLINK_KOBJECT_UEVENT,
            )
        };
        if fd < 0 {
            return Err(with_context(
                "open kernel uevent socket",
                Path::new("/sys/class/block"),
                io::Error::last_os_error(),
            ));
        }
        // SAFETY: fd is a fresh descriptor with no other owner.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: sockaddr_nl is plain data; zero is a valid start and family
        // and multicast group are set below.
        let mut address: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
        address.nl_family = libc::AF_NETLINK as libc::sa_family_t;
        // Group 1 is the kernel-to-userspace kobject uevent group
        // (`NETLINK_KOBJECT_UEVENT`); nl_pid 0 lets the kernel assign the port.
        address.nl_groups = 1;
        // SAFETY: address is initialized, fd is live, and bind retains neither.
        let bound = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                std::ptr::addr_of!(address).cast(),
                std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
            )
        };
        if bound < 0 {
            return Err(with_context(
                "bind kernel uevent socket",
                Path::new("/sys/class/block"),
                io::Error::last_os_error(),
            ));
        }
        Ok(Self { fd })
    }
}

#[cfg(target_os = "linux")]
impl NamespaceWatch for UeventWatch {
    fn wait(&mut self, controller: &str, deadline: Instant) -> io::Result<()> {
        loop {
            let timeout = remaining(deadline).map_err(|_| namespace_appear_timeout())?;
            let mut descriptor = libc::pollfd {
                fd: self.fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let timeout = libc::timespec {
                tv_sec: timeout.as_secs() as libc::time_t,
                tv_nsec: timeout.subsec_nanos() as libc::c_long,
            };
            // SAFETY: descriptor points to one valid pollfd and timeout to one
            // valid timespec; ppoll retains neither.
            let result = unsafe { libc::ppoll(&mut descriptor, 1, &timeout, std::ptr::null()) };
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(with_context(
                    "poll kernel uevent socket",
                    Path::new("/sys/class/block"),
                    error,
                ));
            }
            if result == 0 {
                return Err(namespace_appear_timeout());
            }
            // POLLERR with no payload (or a dropped-message overrun) is a
            // wake to rescan sysfs and re-verify the controller, never a fatal
            // namespace-open error.
            let mut relevant = descriptor.revents & libc::POLLERR != 0;
            let mut buffer = [0u8; 4096];
            loop {
                // SAFETY: fd is live, buffer is writable for its length, and
                // MSG_DONTWAIT prevents blocking after ppoll.
                let received = unsafe {
                    libc::recv(
                        self.fd.as_raw_fd(),
                        buffer.as_mut_ptr().cast(),
                        buffer.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if received < 0 {
                    let error = io::Error::last_os_error();
                    if error.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if error.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    if error.raw_os_error() == Some(libc::ENOBUFS) {
                        // The kernel dropped one or more uevents after queue
                        // overflow; rescan sysfs instead of failing the open.
                        relevant = true;
                        break;
                    }
                    return Err(with_context(
                        "read kernel uevent socket",
                        Path::new("/sys/class/block"),
                        error,
                    ));
                }
                if received == 0 {
                    break;
                }
                if uevent_relevant(&buffer[..received as usize], controller) {
                    relevant = true;
                }
            }
            if relevant {
                return Ok(());
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub(super) fn kernel_namespace_watch() -> io::Result<Box<dyn NamespaceWatch>> {
    Ok(Box::new(UeventWatch::open()?))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn kernel_namespace_watch() -> io::Result<Box<dyn NamespaceWatch>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "kernel namespace uevent watch requires Linux",
    ))
}

/// Parses the kernel's NUL-separated kobject uevent payload. Wake on any block
/// namespace add/change/remove, any NVMe controller event, or any event naming
/// this controller; every wake re-verifies the pinned controller and rescans.
pub(super) fn uevent_relevant(message: &[u8], controller: &str) -> bool {
    let mut action = None;
    let mut subsystem = None;
    let mut related = false;
    for token in message.split(|byte| *byte == 0) {
        if let Some(value) = token.strip_prefix(b"ACTION=") {
            action = Some(value);
        } else if let Some(value) = token.strip_prefix(b"SUBSYSTEM=") {
            subsystem = Some(value);
        }
        if !controller.is_empty()
            && token
                .windows(controller.len())
                .any(|window| window == controller.as_bytes())
        {
            related = true;
        }
    }
    let lifecycle = action.is_some_and(|action| {
        action == b"add"
            || action == b"change"
            || action == b"remove"
            || action == b"offline"
            || action == b"bind"
            || action == b"unbind"
    });
    let scoped = subsystem.is_some_and(|subsystem| {
        subsystem == b"block" || subsystem == b"nvme" || subsystem == b"nvme-subsystem"
    });
    lifecycle && (scoped || related)
}
