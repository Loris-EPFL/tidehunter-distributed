use super::*;

fn refusal(errno: i32) -> io::Error {
    transient_fabrics_rejection(fabrics_connect_error(io::Error::from_raw_os_error(errno)))
}

#[test]
fn only_refusals_that_pass_by_themselves_are_retried() {
    for errno in [libc::ECONNRESET, libc::ECONNREFUSED, libc::ENOMEM] {
        assert!(is_refused_connect(&refusal(errno)), "errno {errno}");
    }
    for error in [
        refusal(libc::EINVAL),
        ambiguous_fabrics_failure(fabrics_connect_error(io::Error::from_raw_os_error(
            libc::ECONNRESET,
        ))),
        io::Error::from_raw_os_error(libc::ECONNRESET),
    ] {
        assert!(!is_refused_connect(&error), "{error}");
        let mut connects = 0;
        let result: io::Result<()> = retry_refused_connect(
            "nqn",
            || Some(Instant::now() + Duration::from_secs(60)),
            || {
                connects += 1;
                Err(io::Error::new(error.kind(), error.to_string()))
            },
        );
        assert!(result.is_err() && connects == 1, "{connects} connects");
    }
}

#[test]
fn no_retry_starts_with_less_time_left_than_an_attempt_takes() {
    let until = Instant::now() + Duration::from_secs(3);
    let mut connects = 0;
    let result: io::Result<()> = retry_refused_connect(
        "nqn",
        || Some(until),
        || {
            connects += 1;
            // An attempt that takes most of the bound.
            std::thread::sleep(Duration::from_secs(2));
            Err(refusal(libc::ECONNRESET))
        },
    );
    assert!(result.is_err_and(|error| is_refused_connect(&error)));
    assert_eq!(connects, 1, "a second attempt could not finish in time");
}

#[test]
fn a_refused_connect_is_retried_until_it_succeeds_or_may_not_start() {
    // (refusals before success, times `until` allows, connects made)
    for (refusals, allowed, expected) in [
        (5, u32::MAX, 6),
        // It may not start: no wait and no second connect.
        (5, 0, 1),
        // It ends during the first wait: no connect after it.
        (5, 1, 1),
        (5, 2, 2),
    ] {
        let mut asked = 0;
        let mut connects = 0;
        let result = retry_refused_connect(
            "nqn",
            || {
                asked += 1;
                (asked <= allowed).then(|| Instant::now() + Duration::from_secs(60))
            },
            || {
                connects += 1;
                if connects > refusals {
                    Ok(())
                } else {
                    Err(refusal(libc::ECONNRESET))
                }
            },
        );
        assert_eq!(connects, expected, "{refusals} refusals, {allowed} allowed");
        assert_eq!(result.is_ok(), connects > refusals, "{result:?}");
    }
}
