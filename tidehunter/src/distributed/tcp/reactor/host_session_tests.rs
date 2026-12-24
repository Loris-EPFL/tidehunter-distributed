use super::{PROTOCOL, Request, first_request_binding};

/// A bound status and a bound probe both bind the first host request to that
/// database; the host-scoped status keeps host scope.
#[test]
fn a_bound_status_or_probe_binds_the_first_host_request() {
    let database = [7; 16];
    for request in [
        Request::Status {
            protocol: PROTOCOL,
            database: Some(database),
        },
        Request::SessionProbe {
            protocol: PROTOCOL,
            database: Some(database),
        },
    ] {
        assert_eq!(
            first_request_binding(&request).expect("a bound first request"),
            Some(database),
            "a bound first request binds its database"
        );
    }
    assert_eq!(
        first_request_binding(&Request::Status {
            protocol: PROTOCOL,
            database: None,
        })
        .expect("a host-scoped status"),
        None,
        "a host-scoped status keeps host scope"
    );
}

/// A host-scoped probe and a wrong-protocol first request are refused before
/// the session can route anywhere.
#[test]
fn a_host_scoped_or_wrong_protocol_probe_is_refused() {
    for request in [
        Request::SessionProbe {
            protocol: PROTOCOL,
            database: None,
        },
        Request::SessionProbe {
            protocol: PROTOCOL + 1,
            database: Some([1; 16]),
        },
        Request::Status {
            protocol: PROTOCOL + 1,
            database: None,
        },
    ] {
        assert!(
            first_request_binding(&request).is_err(),
            "a host-scoped or wrong-protocol first request must be refused"
        );
    }
}
