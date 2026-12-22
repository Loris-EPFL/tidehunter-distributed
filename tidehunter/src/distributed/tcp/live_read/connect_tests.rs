//! The connect budget and the typed class of a connect deadline.

use super::*;

#[test]
fn connect_budget_takes_the_earlier_deadline() {
    let since = Instant::now();
    let call = since + Duration::from_secs(5);
    assert_eq!(
        connect_budget(call, since, Duration::from_secs(2)),
        since + Duration::from_secs(2),
        "the connect budget caps a later call deadline"
    );
    assert_eq!(
        connect_budget(
            since + Duration::from_secs(1),
            since,
            Duration::from_secs(2)
        ),
        since + Duration::from_secs(1),
        "an earlier call deadline stays the bound"
    );
    assert_eq!(
        connect_budget(call, since, Duration::from_secs(9)),
        call,
        "a budget later than the call does not extend it"
    );
}

#[test]
fn connect_budget_counts_from_the_first_attempt() {
    let since = Instant::now();
    let first = connect_budget(
        since + Duration::from_secs(9),
        since,
        Duration::from_secs(2),
    );
    // A later call deadline does not move the budget: the elapsed connect
    // time is charged once, by `since`, and never subtracted again.
    let later = connect_budget(
        since + Duration::from_secs(30),
        since,
        Duration::from_secs(2),
    );
    assert_eq!(
        first, later,
        "the connect budget is fixed by the first attempt"
    );
    assert_eq!(
        first,
        since + Duration::from_secs(2),
        "the budget is the first attempt plus the connect timeout"
    );
}

#[test]
fn a_connect_timeout_keeps_its_class() {
    let ConnectError::Failed(deadline) =
        failed_io(std::io::Error::from(std::io::ErrorKind::TimedOut))
    else {
        panic!("a deadline is a failed setup, not a full pool");
    };
    assert_eq!(
        deadline.kind(),
        std::io::ErrorKind::TimedOut,
        "the connect deadline keeps its class: {deadline}"
    );
    let ConnectError::Failed(other) =
        failed_io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
    else {
        panic!("a refused connect is a failed setup, not a full pool");
    };
    assert_ne!(
        other.kind(),
        std::io::ErrorKind::TimedOut,
        "only a deadline keeps the timeout class: {other}"
    );
    let ConnectError::Failed(rejected) =
        failed_io(crate::distributed::nvmeof::live_connect::definitive_rejection_for_test())
    else {
        panic!("a definite rejection is a failed setup, not a full pool");
    };
    assert_eq!(
        rejected.kind(),
        std::io::ErrorKind::ConnectionReset,
        "a definitive connect rejection keeps its transient class: {rejected}"
    );
    assert!(
        rejected.is_connect_rejected(),
        "the definite rejection carries its typed marker: {rejected}"
    );
    let ConnectError::Failed(plain) =
        failed_io(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
    else {
        panic!("a plain reset is a failed setup, not a full pool");
    };
    assert!(
        !plain.is_connect_rejected(),
        "a generic control-session reset is not a connect rejection: {plain}"
    );
    assert_ne!(
        plain.kind(),
        std::io::ErrorKind::ConnectionReset,
        "a generic reset keeps its fatal class: {plain}"
    );
}

#[test]
fn a_spent_pool_budget_is_a_timeout() {
    let error = pool_deadline(std::io::Error::from(std::io::ErrorKind::WouldBlock));
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a full pool at its connect deadline is a timeout: {error}"
    );
}

#[test]
fn a_pool_resource_bound_is_a_distinct_connect_class() {
    use crate::distributed::nvmeof::live_pool::{
        ControllerBudgetExhausted, ControllerResourceBudget, controller_budget_exhausted,
    };
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry {
        io_queues: 1,
        queue_size: 32,
        poll_queues: 0,
    };
    let error = std::io::Error::new(
        std::io::ErrorKind::OutOfMemory,
        ControllerBudgetExhausted {
            geometry,
            used: (64, 2),
            requested: (64, 2),
            budget: ControllerResourceBudget {
                max_mr: 64,
                max_qp: 2,
            },
        },
    );
    let ConnectError::BudgetExhausted(bound) = failed_io(error) else {
        panic!("a pool resource bound must not be a generic failed setup");
    };
    assert_eq!(
        bound.kind(),
        std::io::ErrorKind::OutOfMemory,
        "the bound keeps its error class: {bound}"
    );
    assert!(
        controller_budget_exhausted(&bound),
        "the bound keeps its typed marker: {bound}"
    );
}
