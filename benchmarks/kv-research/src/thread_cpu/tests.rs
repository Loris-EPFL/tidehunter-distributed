use super::{ThreadCpuRecorder, current_tid, parse_stat};
use std::sync::Arc;
use std::sync::mpsc;

/// The command name is the only field that can hold a space or a closing
/// parenthesis; a naive split on whitespace misnumbers every later field.
#[test]
fn stat_parse_keeps_field_numbers_after_a_parenthesised_command_name() {
    let line = "1234 (kv research (x)) S 1 1234 1234 0 -1 4194560 500 0 0 0 12 34 0 0 20 0 1 0 100 0 0 0 0 0 0";
    let sample = parse_stat(line).expect("the synthetic stat line parses");
    assert_eq!(sample.tid, 1234, "pid field of {line}");
    assert_eq!(sample.name, "kv research (x)", "command name of {line}");
    assert_eq!(sample.utime, 12, "utime is field 14 of {line}");
    assert_eq!(sample.stime, 34, "stime is field 15 of {line}");
    assert_eq!(sample.ticks(), 46, "utime+stime of {line}");
}

#[test]
fn stat_parse_rejects_a_line_without_a_command_name() {
    assert!(
        parse_stat("1234 S 1 1234").is_none(),
        "a stat line without parentheses holds no command name"
    );
}

/// A thread that exits inside the window must appear in the table: the end
/// sweep cannot see it, which is the whole defect this recorder fixes.
#[test]
fn an_exiting_thread_appears_in_the_window_table() {
    let recorder = Arc::new(ThreadCpuRecorder::default());
    recorder.open();
    recorder.note_pool(true);
    let probe = Arc::clone(&recorder);
    let (tid_tx, tid_rx) = mpsc::channel();
    let probe_thread = std::thread::Builder::new()
        .name("tid-probe".to_owned())
        .spawn(move || {
            let tid = current_tid().expect("the probe thread has a tid");
            tid_tx.send(tid).expect("the test still listens");
            // Spin a little so the kernel accounts at least one tick when the
            // clock allows it; the assertion below does not depend on it.
            let started = std::time::Instant::now();
            while started.elapsed() < std::time::Duration::from_millis(20) {
                std::hint::black_box(started.elapsed());
            }
            probe.record_current_thread_exit();
        })
        .expect("spawn the probe thread");
    let tid = tid_rx.recv().expect("the probe reports its tid");
    probe_thread.join().expect("the probe joins");
    let artifact = recorder.close();
    assert_eq!(
        artifact["clock_ticks_per_second"].as_u64(),
        Some(super::clock_ticks_per_second()),
        "the artifact states the conversion it used: {artifact}"
    );
    assert_eq!(
        artifact["dispatch"]["direct_pools"].as_u64(),
        Some(1),
        "the direct pool count survives the window: {artifact}"
    );
    assert_eq!(
        artifact["dispatch"]["worker_pools"].as_u64(),
        Some(0),
        "no worker pool was created in the window: {artifact}"
    );
    let rows = artifact["threads"]
        .as_array()
        .unwrap_or_else(|| panic!("threads array present: {artifact}"));
    let row = rows
        .iter()
        .find(|row| row["tid"].as_u64() == Some(u64::from(tid)))
        .unwrap_or_else(|| panic!("thread {tid} missing from {artifact}"));
    assert_eq!(
        row["sampled"], "thread_exit",
        "thread {tid} is covered by its own exit sample: {artifact}"
    );
    assert_eq!(row["name"], "tid-probe", "kernel thread name: {artifact}");
    assert!(
        artifact["process"]["available"].as_bool() == Some(true),
        "the process bracket is readable: {artifact}"
    );
    let attributed = artifact["attributed"]["cpu_ticks"]
        .as_u64()
        .unwrap_or_else(|| panic!("attributed ticks present: {artifact}"));
    assert!(
        attributed >= row["cpu_ticks"].as_u64().unwrap_or(0),
        "attributed total covers every row: {artifact}"
    );
}

#[test]
fn a_closed_window_records_no_exit_sample() {
    let recorder = Arc::new(ThreadCpuRecorder::default());
    let probe = Arc::clone(&recorder);
    std::thread::Builder::new()
        .name("tid-closed".to_owned())
        .spawn(move || probe.record_current_thread_exit())
        .expect("spawn the probe thread")
        .join()
        .expect("the probe joins");
    let artifact = recorder.close();
    let rows = artifact["threads"]
        .as_array()
        .unwrap_or_else(|| panic!("threads array present: {artifact}"));
    assert!(
        rows.iter().all(|row| row["sampled"] != "thread_exit"),
        "no thread records itself outside a window: {artifact}"
    );
}
