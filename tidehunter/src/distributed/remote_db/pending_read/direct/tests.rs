use super::*;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;

fn noop() -> ControlCommand {
    ControlCommand::Hook(HookCommand::Noop)
}

/// Fills a mailbox of one, lets a second sender wait for room, and returns the
/// channel that reports how its send ended.
fn waiting_sender(
    mailbox: &std::sync::Arc<Mailbox>,
) -> mpsc::Receiver<Result<(), ControlSendError>> {
    let far = Instant::now() + Duration::from_secs(120);
    mailbox.send(noop(), far).expect("an empty mailbox");
    let (done, ended) = mpsc::sync_channel(1);
    let mailbox = std::sync::Arc::clone(mailbox);
    std::thread::spawn(move || done.send(mailbox.send(noop(), far)));
    // Long enough for the sender to wait; were it late, the test would still
    // pass.
    std::thread::sleep(Duration::from_millis(50));
    ended
}

pub(in super::super) mod fail_start;
