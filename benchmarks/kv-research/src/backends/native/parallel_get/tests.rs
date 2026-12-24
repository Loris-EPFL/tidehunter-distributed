use super::*;

fn keys(values: &[u8]) -> Vec<Bytes> {
    values
        .iter()
        .map(|value| Bytes::from(vec![*value]))
        .collect()
}

#[test]
fn preserves_key_order_duplicates_and_misses() {
    let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
        if key == b"\x03" {
            Ok(None)
        } else {
            Ok(Some(Bytes::from(key.to_vec())))
        }
    };
    let parallel = ParallelGet::new(get, 2, 4).unwrap();
    let input = keys(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 4]);
    let values = parallel.get_many(&input).unwrap();
    assert_eq!(values.len(), input.len());
    for (value, key) in values.iter().zip(&input) {
        if key.as_ref() == b"\x03" {
            assert!(value.is_none());
        } else {
            assert_eq!(value.as_deref(), Some(key.as_ref()));
        }
    }
}

#[test]
fn returns_a_helper_error() {
    let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
        if key == b"\x02" {
            Err("deliberate native read error".into())
        } else {
            Ok(Some(Bytes::from(key.to_vec())))
        }
    };
    let parallel = ParallelGet::new(get, 1, 4).unwrap();
    let error = parallel.get_many(&keys(&[0, 1, 2, 3, 4])).unwrap_err();
    assert!(error.to_string().contains("deliberate native read error"));
}

#[test]
#[should_panic(expected = "deliberate native read panic")]
fn resumes_a_helper_panic_in_the_caller() {
    let get = |key: &[u8]| -> BackendResult<Option<Bytes>> {
        if key == b"\x02" {
            panic!("deliberate native read panic");
        }
        Ok(Some(Bytes::from(key.to_vec())))
    };
    let parallel = ParallelGet::new(get, 1, 4).unwrap();
    let _ = parallel.get_many(&keys(&[0, 1, 2, 3, 4]));
}

#[test]
fn rejects_width_one_or_no_callers() {
    let get = |_: &[u8]| -> BackendResult<Option<Bytes>> { Ok(None) };
    assert!(ParallelGet::new(get, 1, 1).is_err());
    assert!(ParallelGet::new(get, 0, 4).is_err());
}
