use super::*;

pub(super) const REFUSED_CONNECT_FIRST_BACKOFF: Duration = Duration::from_millis(1);

pub(super) const REFUSED_CONNECT_MAX_BACKOFF: Duration = Duration::from_millis(100);

/// Time a retry needs beyond twice the last attempt, so that a slower attempt
/// is not cut by its deadline.
pub(super) const REFUSED_CONNECT_MARGIN: Duration = Duration::from_millis(10);

/// Run `connect`, and run it again while it is refused
/// ([`is_refused_connect`]), with a growing backoff. `until` names the instant
/// before which another attempt may start, or `None` when none may; it is read
/// again before and after every wait, so a lease that ends during a wait stops
/// the retries. An attempt starts only with more time left than twice the last
/// one plus [`REFUSED_CONNECT_MARGIN`]: a connect cut by its deadline ends
/// worker-uncertain and quarantines the controller. The last refusal is
/// returned. Sleeps on the calling thread:
/// no caller may hold a lock that another path needs for longer than `until`
/// allows one connect to take.
pub(crate) fn retry_refused_connect<T>(
    nqn: &str,
    until: impl FnMut() -> Option<Instant>,
    connect: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    retry_connect_while(is_refused_connect, nqn, until, connect)
}

/// [`retry_refused_connect`] for the errors that `passes` names.
pub(crate) fn retry_connect_while<T>(
    passes: fn(&io::Error) -> bool,
    nqn: &str,
    mut until: impl FnMut() -> Option<Instant>,
    mut connect: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut timed = move || {
        let started = Instant::now();
        (connect(), started.elapsed())
    };
    let (mut result, mut took) = timed();
    let mut backoff = REFUSED_CONNECT_FIRST_BACKOFF;
    let mut logged = false;
    loop {
        let refusal = match result {
            Err(error) if passes(&error) => error,
            other => return other,
        };
        let Some(left) = until().and_then(|at| at.checked_duration_since(Instant::now())) else {
            return Err(refusal);
        };
        if !logged {
            logged = true;
            eprintln!(
                "live controller connect refused, retrying: nqn={nqn}: {refusal} (if this \
                 repeats, raise vm.min_free_kbytes on the storage owner)"
            );
        }
        std::thread::sleep(backoff.min(left));
        let needed = took * 2 + REFUSED_CONNECT_MARGIN;
        if until().is_none_or(|at| at.saturating_duration_since(Instant::now()) <= needed) {
            return Err(refusal);
        }
        backoff = (backoff * 2).min(REFUSED_CONNECT_MAX_BACKOFF);
        (result, took) = timed();
    }
}

/// Wait for one connect-retry turn within `deadline`.
///
/// Uses the kernel namespace/controller uevent watch from #405 while it is
/// available, resetting the backoff on an event; otherwise it falls back to
/// the same degraded exponential backoff (1 ms doubling to 20 ms) bounded by
/// the deadline. There is no fixed sleep independent of the deadline.
pub(crate) struct ConnectRetryWatch {
    watch: Option<Box<dyn watch::NamespaceWatch>>,
}

impl ConnectRetryWatch {
    pub(crate) fn new() -> Self {
        let watch = if !watch::uevents_reachable() {
            None
        } else {
            match watch::kernel_namespace_watch() {
                Ok(watch) => Some(watch),
                Err(error) => {
                    watch::note_namespace_watch_degraded(&error.to_string());
                    None
                }
            }
        };
        Self { watch }
    }

    pub(crate) fn wait(&mut self, deadline: Instant, backoff: &mut Duration) -> io::Result<()> {
        let left = remaining(deadline)?;
        if let Some(watch) = self.watch.as_deref_mut() {
            // A connect rejection such as the target's queue-install ENOMEM
            // has no namespace/controller event until a retry succeeds. Wake
            // on the event when it arrives, but cap the parked turn by the
            // degraded backoff so the retry itself can make progress.
            let turn = Instant::now() + left.min(*backoff);
            match watch.wait("", turn) {
                Ok(()) => {
                    remaining(deadline)?;
                    *backoff = Duration::from_millis(1);
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                    remaining(deadline)?;
                    *backoff = (*backoff * 2).min(Duration::from_millis(20));
                    return Ok(());
                }
                Err(error) => {
                    watch::note_namespace_watch_degraded(&error.to_string());
                    self.watch = None;
                }
            }
        }
        let wait = remaining(deadline)?.min(*backoff);
        std::thread::sleep(wait);
        remaining(deadline)?;
        *backoff = (*backoff * 2).min(Duration::from_millis(20));
        Ok(())
    }
}
