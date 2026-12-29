//! A forwarding proxy in front of one owner, so a test can lose, delay or
//! silence single connections.

use parking_lot::{Condvar, Mutex};
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The connections a [`Proxy`] holds back, by their order of arrival, and the
/// wake of their release.
type Held = Arc<(Mutex<Range<usize>>, Condvar)>;

/// Forwards each connection to `owner` and counts what the client sends. The
/// first connection after `stall` is set is accepted and never answered.
/// Nothing a client sends on a held connection reaches the owner.
pub(super) struct Proxy {
    pub(super) address: String,
    stall: Arc<AtomicBool>,
    held: Held,
    links: Arc<Mutex<Vec<Link>>>,
}

struct Link {
    client: TcpStream,
    server: TcpStream,
    sent: Arc<AtomicU64>,
}

impl Proxy {
    pub(super) fn start(owner: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a proxy port");
        let address = listener.local_addr().expect("a bound proxy").to_string();
        let stall = Arc::new(AtomicBool::new(false));
        let held: Held = Arc::new((Mutex::new(0..0), Condvar::new()));
        let links = Arc::new(Mutex::new(Vec::new()));
        let (stalled, forwarded) = (Arc::clone(&stall), Arc::clone(&links));
        let gate = Arc::clone(&held);
        std::thread::spawn(move || {
            let mut unanswered = Vec::new();
            for client in listener.incoming() {
                let Ok(client) = client else { break };
                if stalled.swap(false, Ordering::SeqCst) {
                    unanswered.push(client);
                    continue;
                }
                let server = TcpStream::connect(&owner).expect("the owner listens");
                let sent = Arc::new(AtomicU64::new(0));
                let link = {
                    let mut links = forwarded.lock();
                    links.push(Link {
                        client: client.try_clone().expect("a socket handle"),
                        server: server.try_clone().expect("a socket handle"),
                        sent: Arc::clone(&sent),
                    });
                    links.len() - 1
                };
                let mut from = client.try_clone().expect("a socket handle");
                let mut to = server.try_clone().expect("a socket handle");
                let gate = Arc::clone(&gate);
                std::thread::spawn(move || {
                    let mut bytes = [0; 4096];
                    while let Ok(read @ 1..) = from.read(&mut bytes) {
                        sent.fetch_add(read as u64, Ordering::SeqCst);
                        let (held, released) = &*gate;
                        released.wait_while(&mut held.lock(), |held| held.contains(&link));
                        if to.write_all(&bytes[..read]).is_err() {
                            break;
                        }
                    }
                    let _ = to.shutdown(Shutdown::Both);
                });
                let (mut from, mut to) = (server, client);
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(Shutdown::Both);
                });
            }
        });
        Self {
            address,
            stall,
            held,
            links,
        }
    }

    /// How many connections arrived so far.
    pub(super) fn arrived(&self) -> usize {
        self.links.lock().len()
    }

    /// Hold exactly `links`; an empty range releases every connection.
    pub(super) fn hold(&self, links: Range<usize>) {
        let (held, released) = &*self.held;
        *held.lock() = links;
        released.notify_all();
    }

    /// Cuts every connection that sends while `during` runs, and leaves the
    /// next new one unanswered. Returns how many it cut.
    pub(super) fn cut_the_senders(&self, during: impl FnOnce()) -> usize {
        let sent = |link: &Link| link.sent.load(Ordering::SeqCst);
        let before: Vec<u64> = self.links.lock().iter().map(sent).collect();
        during();
        self.stall.store(true, Ordering::SeqCst);
        let links = self.links.lock();
        let senders = links
            .iter()
            .zip(before)
            .filter(|(link, before)| sent(link) != *before);
        senders
            .map(|(link, _)| {
                let _ = link.client.shutdown(Shutdown::Both);
                let _ = link.server.shutdown(Shutdown::Both);
            })
            .count()
    }
}
