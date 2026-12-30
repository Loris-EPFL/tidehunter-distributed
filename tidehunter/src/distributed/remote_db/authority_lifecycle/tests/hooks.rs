use crate::distributed::remote_db::authority_lifecycle::AuthorityStep;
use std::cell::RefCell;
use std::io;
use std::sync::Arc;

/// Returning an error abandons the operation exactly at its step (a crash with
/// that image).
pub(in crate::distributed::remote_db::authority_lifecycle) type StepHook =
    Arc<dyn Fn(AuthorityStep) -> io::Result<()> + Send + Sync>;

std::thread_local! {
    /// Per-thread: open and drop run every step on the calling thread.
    static STEP_HOOK: RefCell<Option<StepHook>> = const { RefCell::new(None) };
}

/// Install (or clear) this thread's lifecycle step hook.
pub(in crate::distributed::remote_db::authority_lifecycle) fn set_step_hook(
    hook: Option<StepHook>,
) {
    STEP_HOOK.with(|slot| *slot.borrow_mut() = hook);
}

pub(in crate::distributed::remote_db::authority_lifecycle) fn step(
    step: AuthorityStep,
) -> io::Result<()> {
    let hook = STEP_HOOK.with(|slot| slot.borrow().clone());
    hook.map_or(Ok(()), |hook| hook(step))
}
