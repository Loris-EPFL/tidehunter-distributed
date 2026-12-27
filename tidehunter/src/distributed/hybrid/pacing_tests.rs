use super::*;

/// Feeds one sample a second of `rates` in MiB/s; returns the signal after
/// each.
fn signals(load: &mut WriterLoad, rates: &[u64]) -> Vec<bool> {
    let (mut now, mut bytes) = load.last.unwrap_or_else(|| {
        let start = (Instant::now(), 0);
        load.sample(start.0, start.1);
        start
    });
    rates
        .iter()
        .map(|rate| {
            now += Duration::from_secs(1);
            bytes += rate << 20;
            load.sample(now, bytes)
        })
        .collect()
}

/// A save that slows closed-loop writers must not read as idle.
#[test]
fn a_slowed_constant_load_stays_busy() {
    let mut load = WriterLoad::default();
    assert_eq!(signals(&mut load, &[1000, 1000]), [true, true]);
    assert_eq!(
        signals(&mut load, &[600, 300, 700, 260, 1000]),
        [true; 5],
        "a rate above a quarter of the peak is busy"
    );
}

#[test]
fn writers_that_stop_read_idle_and_busy_again_above_half_the_peak() {
    let mut load = WriterLoad::default();
    signals(&mut load, &[1000, 1000]);
    assert_eq!(signals(&mut load, &[0, 0, 0]), [true, true, false]);
    assert_eq!(
        signals(&mut load, &[400, 600]),
        [false, true],
        "the gap between the two thresholds"
    );
}

/// A trickle of writes has a high rate against its own peak, and is idle.
#[test]
fn a_trickle_is_idle() {
    let mut load = WriterLoad::default();
    let start = Instant::now();
    for second in 0..4 {
        let busy = load.sample(start + Duration::from_secs(second), second * 4096);
        assert!(!busy, "second {second}");
    }
}

/// The comparison profile with native's 128 GiB interval must not let a paced
/// save add 512 GiB of replay.
#[test]
fn a_long_root_interval_does_not_lengthen_the_replay_limit() {
    const GIB: u64 = 1 << 30;
    for (interval, limit) in [(8, 32), (128, 32), (1, 4)] {
        assert_eq!(
            replay_limit(interval * GIB),
            limit * GIB,
            "interval of {interval} GiB"
        );
    }
}

#[test]
fn the_pause_shrinks_so_that_the_rest_fits_the_replay_limit() {
    let second = Duration::from_secs(1);
    let chunk = Duration::from_millis(100);
    let pause = |chunks_left, written| {
        pause_within_limit(chunk * 3, chunk, chunks_left, written, 1000, second)
    };
    assert_eq!(pause(10, 0), chunk * 3, "no writes, no limit");
    assert_eq!(pause(2, 100), chunk * 3, "9 s left for 2 chunks");
    // 500 of 1,000 written in 1 s leave 1 s for 5 chunks of 100 ms.
    assert_eq!(pause(5, 500), Duration::from_millis(100));
    assert_eq!(pause(20, 500), Duration::ZERO, "behind: full speed");
    assert_eq!(pause(1, 2000), Duration::ZERO, "past the limit");
}
