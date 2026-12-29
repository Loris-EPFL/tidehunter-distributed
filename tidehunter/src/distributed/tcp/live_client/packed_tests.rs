use super::leased_tests::Fixture;
use super::{HeldWrite, LeasedSubmit, PackedPages, PackedPendingWrite};
use crate::crc::CrcFrame;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::group::CompleteGroup;
use crate::distributed::group::packed;
use crate::distributed::storage::{PartitionLog, log_stream};
use crate::distributed::tcp::Client;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::os::unix::fs::FileExt;

fn read_extent(client: &Client) -> (Vec<u8>, u64, u64) {
    let extent = &client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .lease
        .extent;
    let start = extent.start;
    let end = client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .written_end;
    let bytes = end.saturating_sub(start) as usize;
    let mut data = vec![0u8; bytes];
    std::fs::File::open(&extent.segment.path)
        .expect("open the owner WAL file")
        .read_exact_at(&mut data, start % extent.segment.bytes)
        .expect("read the written prefix");
    (data, start, end)
}

/// Decode the frame the scan placed at `offset` of the fixture's log.
fn decode_frame(fixture: &Fixture, offset: u64, frame: &[u8]) -> CompleteGroup {
    CompleteGroup::accept(
        &log_stream(&fixture.config.partition),
        offset,
        minibytes::Bytes::copy_from_slice(frame),
    )
    .expect("packed frame decodes")
}

#[test]
fn pack_mode_lays_frames_back_to_back_and_adopts_them() {
    let fixture = Fixture::single_partition(1 << 20);
    let mut client = fixture.writer();

    let first = fixture.batch(1);
    let second = fixture.batch(2);
    let first_len =
        crate::distributed::group::LiveFrame::frame_len_for_batches(std::slice::from_ref(&first))
            .expect("exact length");
    client
        .submit_and_drain_leased_group(1, vec![first])
        .expect("first packed frame");
    client
        .submit_and_drain_leased_group(1, vec![second])
        .expect("second packed frame");
    // The owner re-plans the packed stream from exact lengths; its scan must
    // accept the layout and stop at the zero padding of the last page.
    fixture
        .node
        .log_for_test(1)
        .self_adopt_live_extent()
        .expect("the owner adopts the packed prefix");
    let (bytes, start, end) = read_extent(&client);
    assert_eq!(
        end - start,
        (first_len
            + crate::distributed::group::LiveFrame::frame_len_for_batches(&[fixture.batch(2)])
                .expect("exact length")) as u64,
        "packed stream holds exactly the two frame lengths"
    );
    let scan = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
    )
    .expect("scan");
    assert_eq!(scan.frames.len(), 2, "both frames parse");
    assert_eq!(scan.frames[0].start, start);
    assert_eq!(
        scan.frames[1].start,
        start + u64::from(scan.frames[0].len),
        "the second frame starts where the first ends, with no block rounding"
    );
    assert_ne!(
        scan.frames[1].start % 4096,
        0,
        "a packed frame after a small frame is not block aligned"
    );
    for placed in &scan.frames {
        let offset = usize::try_from(placed.start - start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_frame(&fixture, placed.start, frame);
    }
}

/// Crash cuts across the packed hole path: a frame appended only in memory is
/// invisible on disk, a completed fresh write above an unwritten shared page
/// is unreachable from the root, and the repaired page makes both frames
/// contiguous and valid. The synchronous tier has its own crash-cut coverage
/// in `leased_window_crash_recovers_only_contiguous_prefix`.
#[test]
fn packed_crash_cuts_keep_only_the_contiguous_valid_prefix() {
    fn raw_scan(client: &Client) -> (Vec<packed::PlacedFrame>, packed::ScanStop) {
        let extent = &client
            .live_leased
            .current
            .as_ref()
            .expect("a leased extent")
            .lease
            .extent;
        let start = client
            .live_leased
            .current
            .as_ref()
            .expect("a leased extent")
            .lease
            .extent
            .start;
        let appended = client.live_leased.packed.appended_end();
        let end = packed::page_ceil(appended);
        let mut bytes = vec![0u8; (end - start) as usize];
        std::fs::File::open(&extent.segment.path)
            .expect("open the owner WAL file")
            .read_exact_at(&mut bytes, start % extent.segment.bytes)
            .expect("read the written pages");
        let scan = packed::scan(
            |offset, out| {
                let local = usize::try_from(offset - start).expect("local offset");
                out.copy_from_slice(&bytes[local..local + out.len()]);
                Ok(())
            },
            start,
            end,
            end,
            1024 * 1024,
            usize::MAX,
        )
        .expect("scan the crashed extent");
        (scan.frames, scan.stop)
    }

    // Cut 1: the second frame is appended in the client buffer, never written.
    let fixture = Fixture::single_partition(1 << 20);
    let mut client = fixture.writer();
    assert!(matches!(
        submit_packed_batch(&mut client, fixture.big_batch(1), true),
        LeasedSubmit::Submitted(_)
    ));
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released)
        .expect("frame 1 is written");
    assert_eq!(released.len(), 1);
    assert!(matches!(
        submit_packed_batch(&mut client, fixture.batch(2), false),
        LeasedSubmit::Submitted(_)
    ));
    assert!(client.live_leased.packed.inflight.is_empty());
    assert!(
        client.live_leased.packed.written_end < client.live_leased.packed.appended_end(),
        "the second frame is only in the client buffer"
    );
    let (frames, stop) = raw_scan(&client);
    assert_eq!(frames.len(), 1, "only the durable frame is recovered");
    assert_eq!(stop, packed::ScanStop::Zero, "the buffer tail reads zero");
    drop(client);

    // Cut 2: frame 2's fresh page is written while the shared page is still
    // in flight with frame 1's zero padding there.
    released.clear();
    let fixture = Fixture::single_partition(1 << 20);
    let mut client = fixture.writer();
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    assert!(matches!(
        submit_packed_batch(&mut client, fixture.big_batch(1), true),
        LeasedSubmit::Submitted(_)
    ));
    assert!(matches!(
        submit_packed_batch(&mut client, fixture.big_batch(2), true),
        LeasedSubmit::Submitted(_)
    ));
    assert_eq!(
        client.live_leased.packed.inflight.len(),
        2,
        "the fresh page write and the held shared page write are both in flight"
    );
    let deadline = std::time::Instant::now() + PROGRESS_CAP;
    while client.live_leased.packed.inflight.len() > 1 {
        assert!(std::time::Instant::now() < deadline, "fresh page CQE");
        let _ = client.wait_leased_flights();
        client
            .progress_leased_flights(&mut released)
            .expect("the fresh page completion is harvested");
    }
    assert_eq!(
        client.live_leased.packed.inflight.len(),
        1,
        "the held shared page write remains in flight"
    );
    let slots: Vec<(bool, bool)> = client
        .live_leased
        .slots
        .iter()
        .map(|slot| (slot.completed, slot.released))
        .collect();
    assert_eq!(
        slots,
        vec![(false, false), (false, false)],
        "the later frame's head still lies in the held shared page"
    );
    assert!(
        released.is_empty(),
        "no frame releases while its bytes are not fully covered"
    );
    // A hidden completion does not mean the write already ran: wait for the
    // held page's bytes before scanning the owner file.
    let bytes_deadline = std::time::Instant::now() + PROGRESS_CAP;
    let (frames, stop) = loop {
        let scan = raw_scan(&client);
        if !scan.0.is_empty() {
            break scan;
        }
        assert!(
            std::time::Instant::now() < bytes_deadline,
            "the held page write never reached the owner file"
        );
        let _ = client.wait_leased_flights();
        std::thread::yield_now();
    };
    assert_eq!(
        frames.len(),
        1,
        "the fresh frame above the hole is unreachable from the root"
    );
    assert_eq!(stop, packed::ScanStop::Zero, "the hole reads zero padding");
    // Cut 3: the held page completes and the hole repair makes the stream
    // contiguous.
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released)
        .expect("the hole repair completes");
    assert_eq!(released.len(), 2, "both frames release once");
    let (frames, _) = raw_scan(&client);
    assert_eq!(frames.len(), 2, "both frames are contiguous and valid");
    drop(client);
}

/// A packed assembly over one extent, driven by hand so a test can script
/// completions and page geometry instead of waiting for the device.
struct ScriptedPages {
    pages: PackedPages,
    stream: crate::distributed::frame::Stream,
    fixture: Fixture,
    appended: u64,
}

impl ScriptedPages {
    fn new(fixture: Fixture) -> Self {
        let mut pages = PackedPages::default();
        pages.reset([1; 16], 0);
        Self {
            pages,
            stream: log_stream(&fixture.config.partition),
            fixture,
            appended: 0,
        }
    }

    fn frame(&self, sequence: u64) -> crate::distributed::group::LiveFrame {
        crate::distributed::group::LiveFrame::new(
            vec![self.fixture.batch(sequence)],
            self.fixture.config.partition.group_limits,
        )
        .expect("exact frame")
    }

    /// Append one frame and return its byte range.
    fn push(&mut self, sequence: u64) -> (u64, u64) {
        let frame = self.frame(sequence);
        let start = self.appended;
        self.pages
            .append(start, &frame, &self.stream)
            .expect("append");
        self.appended += frame.len() as u64;
        (start, self.appended)
    }

    /// Append frames while the next one still ends at or below `limit`.
    fn fill_to(&mut self, limit: u64, sequence: &mut u64) {
        while self.appended + self.frame(*sequence).len() as u64 <= limit {
            self.push(*sequence);
            *sequence += 1;
        }
    }

    /// Append one already-built batch as a frame.
    fn push_batch(&mut self, batch: CompleteBatch) -> (u64, u64) {
        let frame = crate::distributed::group::LiveFrame::new(
            vec![batch],
            self.fixture.config.partition.group_limits,
        )
        .expect("exact frame");
        let start = self.appended;
        self.pages
            .append(start, &frame, &self.stream)
            .expect("append");
        self.appended += frame.len() as u64;
        (start, self.appended)
    }

    /// Issue the next page write of at most `max_write` bytes into `disk`, as
    /// the flush does into the queue's buffer.
    fn flush_into(&mut self, disk: &mut Vec<u8>, id: u64, max_write: u64) {
        let Some((base, end)) = self.pages.flush_range(2, max_write) else {
            return;
        };
        let (from, to) = (base as usize, end as usize);
        disk.resize(disk.len().max(to), 0);
        let mut pages = vec![0xaa; to - from];
        self.pages.write_into(base, &mut pages).expect("page write");
        disk[from..to].copy_from_slice(&pages);
        self.pages
            .inflight
            .push(scripted_write(id, base, end, self.appended.min(end)));
    }

    fn complete(&mut self, id: u64) {
        self.pages.complete(id).expect("in flight");
        self.pages.trim_to(self.pages.written_end).expect("trim");
    }
}

/// Frames above the lane limit stay out of the page buffer. Page writes smaller
/// than a frame, completed out of order, leave the exact bytes of the appended
/// frames, shared pages included.
#[test]
fn held_frames_reach_the_pages_as_appended() {
    let mut scripted = ScriptedPages::new(Fixture::large_values(256 * 1024));
    let max_write = 20 * page_end();
    let values = [
        100_000, 10, 70_000, 200_000, 10, 10, 66_000, 66_000, 10, 100_000,
    ];
    let mut expected = Vec::new();
    let mut disk = Vec::new();
    let mut id = 0;
    for (sequence, &value) in values.iter().cycle().take(60).enumerate() {
        let batch = scripted.fixture.value_batch(sequence as u64 + 1, value);
        let frame = crate::distributed::group::LiveFrame::new(
            vec![batch.clone()],
            scripted.fixture.config.partition.group_limits,
        )
        .expect("exact frame");
        let mut bytes = vec![0; frame.len()];
        frame
            .encode_into(&scripted.stream, expected.len() as u64, &mut bytes)
            .expect("encode");
        expected.extend(bytes);
        scripted.push_batch(batch);
        // Writes start and complete at different rates, out of order too.
        if sequence % 3 != 1 {
            id += 1;
            scripted.flush_into(&mut disk, id, max_write);
        }
        if sequence % 4 == 2 {
            let done = match sequence % 8 {
                2 => scripted.pages.inflight.last(),
                _ => scripted.pages.inflight.first(),
            };
            if let Some(done) = done.map(|write| write.id) {
                scripted.complete(done);
            }
        }
    }
    for _ in 0..1000 {
        id += 1;
        scripted.flush_into(&mut disk, id, max_write);
        if let Some(done) = scripted.pages.inflight.first().map(|write| write.id) {
            scripted.complete(done);
        } else if scripted.pages.written_end == scripted.appended {
            break;
        }
    }
    assert_eq!(scripted.pages.written_end, scripted.appended);
    assert!(scripted.pages.held.is_empty(), "a written frame is let go");
    assert_eq!(disk[..expected.len()], expected[..]);
    assert!(disk[expected.len()..].iter().all(|byte| *byte == 0));
    assert!(
        scripted.pages.buffer.len() < 66_000,
        "a large frame went through the page buffer"
    );
}

/// Random appends, page writes, completions out of order, trims and extent
/// resets: every page image is the appended frames' encoding and zeros after
/// them, held frames included, and the page buffer stays below twice the most
/// bytes it buffered.
#[test]
fn random_page_operations_keep_the_images_and_bound_the_buffer() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    const PAGE: u64 = 4096;
    const VALUES: [usize; 7] = [10, 300, 3_000, 9_000, 66_000, 100_000, 200_000];

    /// The page image of `[base, end)` must be the encoded frames of the
    /// extent that starts at `start`, then zeros.
    fn check(pages: &PackedPages, start: u64, expected: &[u8], base: u64, end: u64) {
        let image = page_write(pages, base, (end - base) as usize);
        let from = (base - start) as usize;
        let written = expected.len().saturating_sub(from).min(image.len());
        assert_eq!(image[..written], expected[from..from + written]);
        assert!(image[written..].iter().all(|&byte| byte == 0));
    }

    let mut scripted = ScriptedPages::new(Fixture::large_values(256 * 1024));
    let mut random = StdRng::seed_from_u64(0x5eed);
    let (mut most_buffered, mut id, mut sequence) = (0, 0, 0);
    let (mut held_frames, mut compactions, mut cursor_trims) = (0, 0, 0);
    for extent in 0..6u64 {
        let start = extent * 1024 * PAGE;
        scripted.pages.reset([1; 16], start);
        let mut expected = Vec::new();
        for _ in 0..300 {
            let head = scripted.pages.head;
            match random.gen_range(0..10) {
                0..=3
                    if scripted.pages.appended_end() - scripted.pages.written_end < 512 * 1024 =>
                {
                    sequence += 1;
                    let value = VALUES[random.gen_range(0..VALUES.len())];
                    let frame = crate::distributed::group::LiveFrame::new(
                        vec![scripted.fixture.value_batch(sequence, value)],
                        scripted.fixture.config.partition.group_limits,
                    )
                    .expect("exact frame");
                    let offset = start + expected.len() as u64;
                    let mut bytes = vec![0; frame.len()];
                    frame
                        .encode_into(&scripted.stream, offset, &mut bytes)
                        .expect("encode");
                    expected.extend(bytes);
                    let held = scripted.pages.held.len();
                    scripted
                        .pages
                        .append(offset, &frame, &scripted.stream)
                        .expect("append");
                    held_frames += scripted.pages.held.len() - held;
                }
                0..=6 => {
                    let max_write = PAGE << random.gen_range(0..8);
                    if let Some((base, end)) = scripted.pages.flush_range(4, max_write) {
                        check(&scripted.pages, start, &expected, base, end);
                        id += 1;
                        let through = scripted.pages.appended_end().min(end);
                        scripted
                            .pages
                            .inflight
                            .push(scripted_write(id, base, end, through));
                    }
                }
                7..=8 if !scripted.pages.inflight.is_empty() => {
                    let at = random.gen_range(0..scripted.pages.inflight.len());
                    scripted.complete(scripted.pages.inflight[at].id);
                }
                _ => {
                    let frontier = random.gen_range(
                        scripted.pages.start..=scripted.pages.written_end.max(scripted.pages.start),
                    );
                    scripted.pages.trim_to(frontier).expect("trim");
                }
            }
            let pages = &scripted.pages;
            compactions += usize::from(head > 0 && pages.head == 0);
            cursor_trims += usize::from(pages.head > head);
            most_buffered = most_buffered.max(pages.filled - pages.head);
            assert!(pages.buffer.len() <= 2 * most_buffered);
            if pages.appended_end() > pages.start {
                let end = packed::page_ceil(pages.appended_end());
                check(pages, start, &expected, pages.start, end);
            }
        }
    }
    assert!(
        held_frames > 50 && compactions > 10 && cursor_trims > 10,
        "the sequences reach held frames, compaction and the cursor: \
         {held_frames} {compactions} {cursor_trims}"
    );
}

/// A large frame that starts in the page an in-flight write ends in does not
/// wait for it: its pages above that one are written beside it.
#[test]
fn a_held_frame_writes_its_free_pages_beside_an_in_flight_write() {
    let mut scripted = ScriptedPages::new(Fixture::large_values(256 * 1024));
    let max_write = 64 * page_end();
    let mut disk = Vec::new();
    let first = scripted.push_batch(scripted.fixture.value_batch(1, 100_000));
    scripted.flush_into(&mut disk, 1, max_write);
    let second = scripted.push_batch(scripted.fixture.value_batch(2, 100_000));
    scripted.flush_into(&mut disk, 2, max_write);
    let writes: Vec<_> = scripted
        .pages
        .inflight
        .iter()
        .map(|write| (write.start, write.end))
        .collect();
    assert_eq!(
        writes,
        [
            (0, packed::page_ceil(first.1)),
            (packed::page_ceil(first.1), packed::page_ceil(second.1)),
        ]
    );
}

/// Each page write of a large frame has its own window: the frame is not late
/// while its latest write is on time.
#[test]
fn a_frame_of_several_writes_takes_the_deadline_of_the_latest() {
    let fixture = Fixture::large_values(256 * 1024);
    let mut client = fixture.writer();

    // Opens the queue with its whole budget, before the writes are made small.
    client
        .submit_and_drain_leased_group(1, vec![fixture.value_batch(1, 10)])
        .expect("warm frame");
    client
        .live_config
        .as_mut()
        .expect("live config")
        .max_inflight_bytes = 64 * 1024;
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.value_batch(2, 200_000)], true,)
            .expect("submit"),
        LeasedSubmit::Submitted(_)
    ));
    // The first write's window is spent when the next write starts.
    let spent = std::time::Instant::now();
    for slot in client.live_leased.slots.iter_mut() {
        slot.deadline = spent;
    }
    client.flush_packed_page().expect("second page write");
    assert_eq!(client.live_leased.packed.inflight.len(), 2);
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released)
        .expect("the frame is on time");
    client.drain_leased_flights(&mut released).expect("drain");
    assert_eq!(released.len(), 1);
}

/// A frame packs batches up to one page write; a larger batch goes alone.
#[test]
fn a_frame_packs_up_to_one_page_write() {
    use crate::distributed::tcp::LiveGroupBudget;
    let fixture = Fixture::large_values(32 << 20);
    let budget = fixture.writer().live_group_budget();
    let empty = LiveGroupBudget::EMPTY_PAYLOAD;
    let batch = |mib: usize| fixture.value_batch(1, mib << 20);
    let (count, payload) = budget.extend(0, empty, &[batch(10)]).expect("first");
    assert!(budget.extend(count, payload, &[batch(5)]).is_some());
    assert!(budget.extend(count, payload, &[batch(10)]).is_none());
    assert!(budget.extend(0, empty, &[batch(20)]).is_some());
}

/// A large frame is on the owner once its own write lands, whether or not the
/// frame after it in its last page was written too.
#[test]
fn a_stop_before_the_shared_page_rewrite_keeps_the_large_frame() {
    let fixture = Fixture::large_values(256 * 1024);
    let large = fixture.value_batch(1, 100_000);
    let small = fixture.value_batch(2, 10);
    for drained in [false, true] {
        let fixture = Fixture::large_values(256 * 1024);
        let mut client = fixture.writer();
        for (batch, queue_empty) in [(large.clone(), true), (small.clone(), false)] {
            assert!(matches!(
                client
                    .submit_leased_group(1, vec![batch], queue_empty)
                    .expect("submit"),
                LeasedSubmit::Submitted(_)
            ));
        }
        let extent = &client
            .live_leased
            .current
            .as_ref()
            .expect("a leased extent")
            .lease
            .extent;
        let (path, start) = (extent.segment.path.clone(), extent.start);
        let offset = start % extent.segment.bytes;
        if drained {
            client.drain_leased_flights(&mut Vec::new()).expect("drain");
        }
        // The queue retires its writes before the client is gone.
        drop(client);
        let mut bytes = vec![0u8; 32 * page_end() as usize];
        std::fs::File::open(path)
            .expect("open the owner WAL file")
            .read_exact_at(&mut bytes, offset)
            .expect("read the extent");
        let scan = packed::scan(
            |at, out| {
                let local = (at - start) as usize;
                out.copy_from_slice(&bytes[local..local + out.len()]);
                Ok(())
            },
            start,
            start + bytes.len() as u64,
            start + bytes.len() as u64,
            512 * 1024,
            usize::MAX,
        )
        .expect("scan");
        let batches: Vec<minibytes::Bytes> = scan
            .frames
            .iter()
            .map(|placed| {
                let at = (placed.start - start) as usize;
                let batch =
                    decode_large(&fixture, placed.start, &bytes[at..at + placed.len as usize]);
                batch.encoded().clone()
            })
            .collect();
        let expected = if drained {
            vec![large.encoded().clone(), small.encoded().clone()]
        } else {
            vec![large.encoded().clone()]
        };
        assert_eq!(batches, expected, "drained: {drained}");
    }
}

/// The one batch of the frame at `offset` of a large-value fixture's log.
fn decode_large(fixture: &Fixture, offset: u64, frame: &[u8]) -> CompleteBatch {
    let group = CompleteGroup::accept(
        &log_stream(&fixture.config.partition),
        offset,
        minibytes::Bytes::copy_from_slice(frame),
    )
    .expect("packed frame decodes");
    assert_eq!(group.batches().len(), 1);
    group.batches()[0].clone()
}

/// The pages the device gets for `[base, base + len)`.
fn page_write(pages: &PackedPages, base: u64, len: usize) -> Vec<u8> {
    let mut out = vec![0xaa; len];
    pages.write_into(base, &mut out).expect("buffered page");
    out
}

/// The page buffer reuses the bytes of earlier frames without zeroing them: a
/// page write still carries exactly the encoded frames and zeros, across a
/// trim and an extent reset, and recovery's scan finds the same end.
#[test]
fn packed_append_over_stale_bytes_writes_the_same_pages() {
    const PAGE: usize = 4096;
    let mut scripted = ScriptedPages::new(Fixture::single_partition(1 << 20));
    let max_frame = scripted.fixture.config.partition.fragment_bytes;
    scripted.pages.buffer = vec![0xaa; 8 * PAGE];
    let mut sequence = 1;
    // The second extent reuses the frames the first one left in the buffer.
    for _extent in 0..2 {
        scripted.pages.reset([1; 16], 0);
        scripted.appended = 0;
        let mut expected = Vec::new();
        // The buffer's first byte, in extent offsets.
        for base in [0, PAGE] {
            scripted.pages.trim_to(base as u64).expect("trim");
            while expected.len() < base + PAGE + 512 {
                let frame = scripted.frame(sequence);
                let mut bytes = vec![0; frame.len()];
                // The extent starts at offset 0 of the log.
                frame
                    .encode_into(&scripted.stream, expected.len() as u64, &mut bytes)
                    .expect("encode");
                expected.extend(bytes);
                scripted.push(sequence);
                sequence += 1;
            }
            let pages = expected.len().next_multiple_of(PAGE);
            let written = page_write(&scripted.pages, base as u64, pages - base);
            assert_eq!(&written[..expected.len() - base], &expected[base..]);
            assert!(
                written[expected.len() - base..]
                    .iter()
                    .all(|&byte| byte == 0)
            );
            // A trimmed buffer starts inside a frame, so recovery's walk is
            // checked from the start of the extent.
            if base == 0 {
                let scan = packed::scan(
                    |offset, out| {
                        let at = usize::try_from(offset).expect("offset");
                        out.copy_from_slice(&written[at..at + out.len()]);
                        Ok(())
                    },
                    0,
                    pages as u64,
                    pages as u64,
                    max_frame,
                    usize::MAX,
                )
                .expect("scan");
                assert_eq!(scan.accepted_end, expected.len() as u64);
                assert_eq!(scan.stop, packed::ScanStop::Zero);
            }
        }
    }
}

/// A page-write record for the scripted state machine, with a deadline that
/// does not fire during the test.
fn scripted_write(id: u64, start: u64, end: u64, through: u64) -> PackedPendingWrite {
    PackedPendingWrite {
        id,
        start,
        end,
        through,
        deadline: std::time::Instant::now() + std::time::Duration::from_secs(60),
        submitted_at: std::time::Instant::now(),
    }
}

/// The exported page size: one packed page write covers whole pages of it.
fn page_end() -> u64 {
    crate::distributed::group::packed::PACKED_PAGE_BYTES
}

#[test]
fn same_page_writes_never_overlap_and_fresh_pages_do() {
    // At most one write of a given page is in flight, so two in-flight
    // page writes never rewrite one block concurrently; writes of distinct
    // pages overlap freely.
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let mut sequence = 1;
    scripted.fill_to(page_end(), &mut sequence);
    let filled = scripted.appended;
    assert!(filled <= page_end() && filled > 0, "one page of frames");
    let (base, end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the first page is writable");
    assert_eq!((base, end), (0, page_end()), "the first write is page 0");
    scripted
        .pages
        .inflight
        .push(scripted_write(7, base, end, filled));
    assert!(
        !scripted.pages.can_flush(2),
        "nothing appended above the page in flight"
    );
    // The next frame starts in page 0 and ends in page 1: it crosses the page
    // boundary its bytes below it were never written at.
    let (cross_start, cross_end) = scripted.push(sequence);
    assert!(
        cross_start <= page_end() && cross_end > page_end(),
        "the frame crosses the page boundary: [{cross_start}, {cross_end})"
    );
    // Its bytes in page 0 wait for that write; its bytes in page 1 are a fresh
    // page, whose write overlaps the page below.
    let (fresh_start, fresh_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("a fresh page above an in-flight page is writable");
    assert_eq!(
        fresh_start,
        page_end(),
        "the fresh write starts above page 0"
    );
    assert!(
        fresh_end >= cross_end,
        "the fresh write covers the crossing frame's tail"
    );
    assert!(
        fresh_end <= page_end() * 2,
        "the fresh write covers only the page it starts in: {fresh_end}"
    );
    scripted
        .pages
        .inflight
        .push(scripted_write(8, fresh_start, fresh_end, scripted.appended));
    for (start, end) in [(base, end), (fresh_start, fresh_end)] {
        assert!(
            start.is_multiple_of(page_end()) && end.is_multiple_of(page_end()),
            "every packed write is a whole page range: [{start}, {end})"
        );
    }
    assert!(
        end <= fresh_start || fresh_end <= base,
        "in-flight page ranges [{base}, {end}) and [{fresh_start}, {fresh_end}) overlap"
    );
    assert!(
        !scripted.pages.can_flush(2),
        "the in-flight bound of two is reached"
    );
    assert!(
        !scripted.pages.covers(cross_start, cross_end),
        "a frame crossing into the fresh page is not written by either write alone"
    );
}

#[test]
fn out_of_order_completion_advances_only_the_contiguous_frontier() {
    // The device may complete the fresh page before the rewrite of the page
    // below. The release gate must then stay below the hole: no frame above it
    // is released, and the rewrite of the covered page bridges it.
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let mut sequence = 1;
    scripted.fill_to(page_end(), &mut sequence);
    let first_fill = scripted.appended;
    let (first_start, first_end) = scripted.pages.flush_range(2, u64::MAX).expect("page 0");
    scripted
        .pages
        .inflight
        .push(scripted_write(1, first_start, first_end, first_fill));
    let (cross_start, cross_end) = scripted.push(sequence);
    assert!(cross_start <= page_end() && cross_end > page_end());
    let (fresh_start, fresh_end) = scripted.pages.flush_range(2, u64::MAX).expect("fresh page");
    scripted
        .pages
        .inflight
        .push(scripted_write(2, fresh_start, fresh_end, scripted.appended));
    // The fresh page completes first: it lies above a hole, so the contiguous
    // frontier does not move.
    assert_eq!(
        scripted.pages.complete(2).map(|entry| entry.id),
        Some(2),
        "the fresh page completed"
    );
    assert_eq!(
        scripted.pages.written_end, 0,
        "a completion above a hole advances nothing"
    );
    assert!(
        scripted.pages.covers(fresh_start, scripted.appended),
        "the fresh page's own frame bytes are on disk"
    );
    assert!(
        !scripted.pages.covers(cross_start, cross_end),
        "the crossing frame waits for the page below"
    );
    // The fresh page is already written; rewriting it again would duplicate
    // every page it covers while page 0 is still in flight.
    assert_eq!(
        scripted.pages.flush_range(2, u64::MAX),
        None,
        "no rewrite above the hole is issued"
    );
    assert_eq!(
        scripted.pages.complete(1).map(|entry| entry.id),
        Some(1),
        "page 0 completed"
    );
    assert_eq!(
        scripted.pages.written_end, first_fill,
        "page 0's fill is the contiguous frontier"
    );
    assert!(
        !scripted.pages.covers(cross_start, cross_end),
        "the crossing frame still needs the bytes appended into page 0"
    );
    // Only the uncovered hole page is rewritten; the completed fresh page is
    // not written a second time.
    let (rewrite_start, rewrite_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the uncovered hole page may be rewritten");
    assert_eq!(
        (rewrite_start, rewrite_end),
        (0, page_end()),
        "the rewrite covers the hole page only"
    );
    scripted.pages.inflight.push(scripted_write(
        3,
        rewrite_start,
        rewrite_end,
        scripted.appended.min(rewrite_end),
    ));
    assert_eq!(
        scripted.pages.complete(3).map(|entry| entry.id),
        Some(3),
        "the rewrite completed"
    );
    assert_eq!(
        scripted.pages.written_end, scripted.appended,
        "the rewrite bridges the hole and the whole stream is covered"
    );
    assert!(
        scripted.pages.covers(cross_start, cross_end),
        "the crossing frame is covered by both writes"
    );
}

/// A completion that merges the first of three done intervals must not move
/// the last interval in front: `flush_range` and `covers` walk `done` in order.
#[test]
fn completing_the_first_of_three_intervals_keeps_done_sorted() {
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    scripted.pages.written_end = 0;
    scripted.pages.done = vec![(4096, 5000), (8192, 9000), (12288, 13000)];
    scripted
        .pages
        .inflight
        .push(scripted_write(1, 0, 4096, 4096));
    assert!(
        scripted.pages.complete(1).is_some(),
        "the in-flight write completes"
    );
    assert_eq!(
        scripted.pages.done,
        vec![(8192, 9000), (12288, 13000)],
        "the remaining intervals keep ascending order"
    );
    assert_eq!(scripted.pages.written_end, 5000);
    assert!(
        scripted.pages.covers(8192, 9000),
        "the interval moved from the tail is still covered"
    );
    assert!(
        scripted.pages.covers(12288, 13000),
        "the last interval is still covered"
    );
}

#[test]
fn a_fully_written_mid_page_frontier_is_not_flushable() {
    // With nothing appended above the frontier the page prefix is already on
    // disk. A flush there would only add submitted page bytes and hold a page
    // write in flight, so the switch could never observe a settled page.
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let mut sequence = 1;
    scripted.fill_to(page_end(), &mut sequence);
    let (start, end) = scripted.pages.flush_range(2, u64::MAX).expect("page 0");
    scripted
        .pages
        .inflight
        .push(scripted_write(1, start, end, scripted.appended));
    scripted.pages.complete(1).expect("page 0 completed");
    assert!(
        scripted.pages.written_end < page_end(),
        "the frontier sits mid-page"
    );
    assert_eq!(scripted.pages.written_end, scripted.appended);
    assert!(
        !scripted.pages.can_flush(2),
        "nothing new is appended above the frontier"
    );
}

#[test]
fn page_write_window_one_reproduces_the_serial_page_sequence() {
    // `page_write_window = 1` is the serial page sequence: one write in flight,
    // and nothing else until it completes.
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let mut sequence = 1;
    scripted.fill_to(page_end(), &mut sequence);
    let (start, end) = scripted.pages.flush_range(1, u64::MAX).expect("page 0");
    scripted
        .pages
        .inflight
        .push(scripted_write(1, start, end, scripted.appended));
    // A page's worth of appends above the write in flight still waits.
    while scripted.appended <= page_end() {
        scripted.push(sequence);
        sequence += 1;
    }
    assert!(
        !scripted.pages.can_flush(1),
        "one in-flight write admits no other, exactly as the single-flight rule"
    );
    assert!(scripted.pages.can_flush(2), "the default admits a second");
}

/// Main item 1: `unwritten_bytes()` reads 0 while a higher in-flight write
/// already covers `appended_end`, so the hole below it must still flush as
/// soon as its own page is free, while that higher write is in flight.
#[test]
fn hole_below_a_large_in_flight_write_flushes_while_it_is_in_flight() {
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let mut sequence = 1;
    scripted.fill_to(page_end(), &mut sequence);
    let first_fill = scripted.appended;
    assert!(
        first_fill < page_end(),
        "the first frame group stops inside page 0"
    );
    let (first_start, first_end) = scripted.pages.flush_range(2, u64::MAX).expect("page 0");
    assert_eq!((first_start, first_end), (0, page_end()));
    scripted
        .pages
        .inflight
        .push(scripted_write(1, first_start, first_end, first_fill));
    // A frame large enough to reach past page 0 writes fresh pages above it.
    let big = scripted.fixture.big_batch(900);
    let (big_start, big_end) = scripted.push_batch(big);
    assert!(big_start <= page_end() && big_end > page_end());
    let (fresh_start, fresh_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("fresh pages above page 0");
    assert_eq!(fresh_start, page_end());
    assert_eq!(
        fresh_end,
        packed::page_ceil(big_end),
        "the fresh write covers every page above page 0 through the big frame"
    );
    scripted
        .pages
        .inflight
        .push(scripted_write(2, fresh_start, fresh_end, scripted.appended));
    assert_eq!(
        scripted.pages.unwritten_bytes(),
        0,
        "the higher in-flight write covers appended_end"
    );
    // The older page completes while the higher fresh write stays in flight.
    assert_eq!(scripted.pages.complete(1).map(|entry| entry.id), Some(1));
    assert_eq!(scripted.pages.written_end, first_fill);
    assert_eq!(
        scripted.pages.unwritten_bytes(),
        0,
        "the higher write still covers appended_end"
    );
    let (hole_start, hole_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the hole page is free while the higher write is in flight");
    assert_eq!((hole_start, hole_end), (0, page_end()));
    scripted.pages.inflight.push(scripted_write(
        3,
        hole_start,
        hole_end,
        scripted.appended.min(hole_end),
    ));
    assert!(
        scripted
            .pages
            .inflight
            .iter()
            .all(|write| write.id == 2 || write.id == 3),
        "the fresh write and the hole repair are both in flight"
    );
    assert_eq!(scripted.pages.complete(2).map(|entry| entry.id), Some(2));
    assert_eq!(scripted.pages.complete(3).map(|entry| entry.id), Some(3));
    assert_eq!(scripted.pages.written_end, scripted.appended);
    assert!(scripted.pages.covers(big_start, big_end));
}

/// Steady stream: the oldest frame becomes covered (and releasable) while a
/// later fresh page write is still in flight, without a drain or a load pause.
#[test]
fn steady_stream_releases_the_oldest_frame_while_a_later_write_is_in_flight() {
    let fixture = Fixture::single_partition(1 << 20);
    let mut scripted = ScriptedPages::new(fixture);
    let first = scripted.push_batch(scripted.fixture.big_batch(1));
    let (first_start, first_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the first page write starts");
    assert_eq!(
        (first_start, first_end),
        (0, packed::page_ceil(first.1)),
        "the first write covers every page through the first frame"
    );
    scripted
        .pages
        .inflight
        .push(scripted_write(1, first_start, first_end, first.1));
    let second = scripted.push_batch(scripted.fixture.big_batch(2));
    let (fresh_start, fresh_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the second frame writes fresh pages in parallel");
    assert_eq!(fresh_start, packed::page_ceil(first.1));
    scripted
        .pages
        .inflight
        .push(scripted_write(2, fresh_start, fresh_end, scripted.appended));
    // Complete the older write and repair the shared hole while the later
    // fresh write is still in flight.
    assert_eq!(scripted.pages.complete(1).map(|entry| entry.id), Some(1));
    let (hole_start, hole_end) = scripted
        .pages
        .flush_range(2, u64::MAX)
        .expect("the shared hole page is written while the later write is in flight");
    assert_eq!(
        (hole_start, hole_end),
        (packed::page_floor(first.1), packed::page_ceil(first.1)),
        "only the frame's shared boundary page is rewritten"
    );
    scripted.pages.inflight.push(scripted_write(
        3,
        hole_start,
        hole_end,
        scripted.appended.min(hole_end),
    ));
    assert!(
        scripted.pages.inflight.iter().any(|write| write.id == 2),
        "a later fresh write is still in flight"
    );
    assert_eq!(scripted.pages.complete(3).map(|entry| entry.id), Some(3));
    assert!(
        scripted.pages.covers(first.0, first.1),
        "the oldest frame is releasable with no drain and no load pause"
    );
    assert!(
        !scripted.pages.covers(second.0, second.1),
        "the later frame still waits for its fresh write"
    );
    assert_eq!(scripted.pages.complete(2).map(|entry| entry.id), Some(2));
    assert!(scripted.pages.covers(second.0, second.1));
    assert_eq!(scripted.pages.written_end, scripted.appended);
}

/// Seal predicate: no in-flight page write seals at once; a frame that ends
/// inside the in-flight page is withheld; a frame that reaches past it can
/// write fresh pages; a full page-write window withholds any frame.
#[test]
fn packed_seal_gate_withholds_only_when_no_fresh_page_can_be_written() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    let small = fixture.batch(50);
    let small_len =
        crate::distributed::group::LiveFrame::frame_len_for_batches(std::slice::from_ref(&small))
            .expect("small length");
    assert!(
        !client.leased_packed_seal_withheld(small_len),
        "a lone write with no in-flight page seals at once"
    );
    let big = fixture.big_batch(1);
    let big_len =
        crate::distributed::group::LiveFrame::frame_len_for_batches(std::slice::from_ref(&big))
            .expect("big length");
    assert!(
        matches!(
            submit_packed_batch(&mut client, big, true),
            LeasedSubmit::Submitted(_)
        ),
        "the first big frame starts a page write"
    );
    let highest_end = client
        .live_leased
        .packed
        .inflight
        .iter()
        .map(|write| write.end)
        .max()
        .expect("one page write in flight");
    let cursor = client
        .live_leased
        .current
        .as_ref()
        .expect("an extent")
        .cursor();
    assert!(
        cursor < highest_end && cursor + small_len as u64 <= highest_end,
        "premise: the small frame ends inside the in-flight page"
    );
    assert!(
        client.leased_packed_seal_withheld(small_len),
        "a frame wholly inside the in-flight page is withheld"
    );
    assert!(
        !client.leased_packed_seal_withheld(big_len),
        "a large frame reaching past the in-flight page writes fresh pages"
    );
    client.set_packed_page_inflight(1);
    assert!(
        client.leased_packed_seal_withheld(big_len),
        "a full page-write window withholds even a large frame"
    );
}

/// Build one fixture batch with a chosen value length.
fn batch_with_value_len(
    fixture: &Fixture,
    shape: &crate::key_shape::KeyShape,
    sequence: u64,
    value_len: usize,
) -> CompleteBatch {
    let base = fixture.batch(sequence);
    let (keyspace, key) = base
        .mutations()
        .iter()
        .find_map(|mutation| match mutation {
            Mutation::Put { keyspace, key, .. } => Some((*keyspace, key.clone())),
            _ => None,
        })
        .expect("the fixture batch carries a put");
    CompleteBatch::new(
        shape,
        base.id().database,
        base.version(),
        vec![Mutation::Put {
            keyspace,
            key,
            value: vec![sequence as u8; value_len].into(),
        }],
        fixture.config.partition.batch_limits,
    )
    .expect("batch of the requested value size")
}

/// Property: over pseudo-random frame sizes and completion orders, no page has
/// two writes in flight, every appended byte is written, and only a frame's
/// first or last (shared boundary) page is ever rewritten.
#[test]
fn random_packed_flushes_keep_pages_disjoint_and_rewrite_only_boundary_pages() {
    use std::collections::BTreeMap;
    let fixture = Fixture::single_partition(1 << 20);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let mut scripted = ScriptedPages::new(fixture);
    let page = page_end();
    let limit = 2usize;
    let max_write = page * 2;
    let values = [32usize, 800, 4000, 5000, 6000, 1500, 64, 3000];
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let mut next_sequence = 1u64;
    let mut next_id = 1u64;
    let mut frames: Vec<(u64, u64)> = Vec::new();
    let mut writes: Vec<(u64, u64)> = Vec::new();
    let mut inflight_ids: Vec<u64> = Vec::new();
    let push_write = |scripted: &mut ScriptedPages,
                      inflight_ids: &mut Vec<u64>,
                      writes: &mut Vec<(u64, u64)>,
                      next_id: &mut u64| {
        let Some((base, end)) = scripted.pages.flush_range(limit, max_write) else {
            return false;
        };
        assert!(
            base.is_multiple_of(page) && end.is_multiple_of(page) && end > base,
            "whole pages only: [{base}, {end})"
        );
        assert!(
            end - base <= max_write,
            "a write respects max_write: [{base}, {end})"
        );
        for existing in &scripted.pages.inflight {
            assert!(
                existing.start >= end || existing.end <= base,
                "page ranges [{base}, {end}) and [{}, {}) overlap in flight",
                existing.start,
                existing.end
            );
        }
        let through = scripted.appended.min(end);
        scripted
            .pages
            .inflight
            .push(scripted_write(*next_id, base, end, through));
        inflight_ids.push(*next_id);
        writes.push((base, end));
        *next_id += 1;
        true
    };
    for _ in 0..160 {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let choice = (rng >> 33) % 3;
        let acted = match choice {
            0 => {
                let value_len = values[(rng as usize / 7) % values.len()];
                let batch =
                    batch_with_value_len(&scripted.fixture, &shape, next_sequence, value_len);
                next_sequence += 1;
                frames.push(scripted.push_batch(batch));
                true
            }
            1 => push_write(&mut scripted, &mut inflight_ids, &mut writes, &mut next_id),
            _ => {
                if inflight_ids.is_empty() {
                    false
                } else {
                    let index = (rng as usize / 11) % inflight_ids.len();
                    let id = inflight_ids.remove(index);
                    assert!(scripted.pages.complete(id).is_some());
                    true
                }
            }
        };
        if !acted {
            let value_len = values[(rng as usize / 13) % values.len()];
            let batch = batch_with_value_len(&scripted.fixture, &shape, next_sequence, value_len);
            next_sequence += 1;
            frames.push(scripted.push_batch(batch));
        }
        for (index, left) in scripted.pages.inflight.iter().enumerate() {
            for right in &scripted.pages.inflight[index + 1..] {
                assert!(
                    left.start >= right.end || right.start >= left.end,
                    "two in-flight writes share a page: {} / {}",
                    left.id,
                    right.id
                );
            }
        }
    }
    for _ in 0..10_000 {
        if scripted.pages.written_end == scripted.appended && scripted.pages.inflight.is_empty() {
            break;
        }
        if push_write(&mut scripted, &mut inflight_ids, &mut writes, &mut next_id) {
            continue;
        }
        assert!(
            !inflight_ids.is_empty(),
            "no flush and no completion left to drain: written={} appended={}",
            scripted.pages.written_end,
            scripted.appended
        );
        // Drain in reverse issue order, the worst order for a hole's frontier.
        let id = inflight_ids.remove(inflight_ids.len() - 1);
        assert!(scripted.pages.complete(id).is_some());
    }
    assert_eq!(
        scripted.pages.written_end, scripted.appended,
        "every appended byte is written"
    );
    assert!(
        scripted.pages.inflight.is_empty(),
        "every page write completed"
    );
    for &(start, end) in &frames {
        assert!(
            scripted.pages.covers(start, end),
            "frame [{start}, {end}) is covered"
        );
    }
    let mut page_writes: BTreeMap<u64, u32> = BTreeMap::new();
    for &(base, end) in &writes {
        let mut page_start = base;
        while page_start < end {
            *page_writes.entry(page_start).or_insert(0) += 1;
            page_start += page;
        }
    }
    let mut page_start = 0u64;
    while page_start < scripted.appended {
        assert!(
            page_writes.get(&page_start).copied().unwrap_or(0) >= 1,
            "page {page_start} was never written"
        );
        page_start += page;
    }
    for &(start, end) in &frames {
        let first = packed::page_floor(start);
        let last = packed::page_floor(end - 1);
        let mut page_start = first;
        while page_start <= last {
            let count = page_writes.get(&page_start).copied().unwrap_or(0);
            assert!(
                count >= 1,
                "frame [{start}, {end}) page {page_start} unwritten"
            );
            if page_start != first && page_start != last {
                assert_eq!(
                    count, 1,
                    "interior page {page_start} of frame [{start}, {end}) was rewritten {count} times"
                );
            }
            page_start += page;
        }
    }
}

/// File and submitted write amplification are read from the production
/// counters, not computed from a model: `leased_bytes` is exact file bytes of
/// released frames and `leased_page_bytes` is what the namespace received.
#[test]
fn pack_mode_measures_file_and_submitted_write_amplification() {
    let fixture = Fixture::native_geometry();
    let mut client = fixture.writer();

    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let config = &fixture.config.partition;
    let before = client.live_counters().expect("live counters").counts();
    let mut expected_file = 0u64;
    let mut value_bytes = 0u64;
    let values = [64usize, 256, 1024, 8 * 1024];
    for (index, value_len) in values.into_iter().enumerate() {
        let original = fixture.batch(100 + index as u64);
        // Keep the fixture's own keyspace and key so the schema check passes;
        // only the value size changes.
        let mutation = original
            .mutations()
            .iter()
            .find_map(|mutation| match mutation {
                Mutation::Put { keyspace, key, .. } => Some(Mutation::Put {
                    keyspace: *keyspace,
                    key: key.clone(),
                    value: vec![7u8; value_len].into(),
                }),
                _ => None,
            })
            .expect("the fixture batch carries a put");
        let batch = CompleteBatch::new(
            &shape,
            original.id().database,
            original.version(),
            vec![mutation],
            config.batch_limits,
        )
        .expect("batch of the requested value size");
        let exact = crate::distributed::group::LiveFrame::frame_len_for_batches(
            std::slice::from_ref(&batch),
        )
        .expect("exact frame length");
        match client
            .submit_leased_group(1, vec![batch], true)
            .expect("packed submission")
        {
            LeasedSubmit::Submitted(_) => {}
            LeasedSubmit::Deferred(_) => {
                panic!("value={value_len}: deferred with spare capacity")
            }
        }
        let mut released = Vec::new();
        client
            .drain_leased_flights(&mut released)
            .expect("packed frame completes");
        assert_eq!(released.len(), 1, "value={value_len}: one frame released");
        expected_file += exact as u64;
        value_bytes += value_len as u64;
    }
    let after = client.live_counters().expect("live counters").counts();
    let file = after.leased_bytes - before.leased_bytes;
    let submitted = after.leased_page_bytes - before.leased_page_bytes;
    assert_eq!(
        file, expected_file,
        "leased_bytes is the exact packed file bytes"
    );
    assert!(
        submitted.is_multiple_of(4096),
        "packed page writes are whole blocks: {submitted}"
    );
    let padded = expected_file.div_ceil(4096) * 4096;
    assert!(
        submitted >= padded,
        "every file page was submitted: submitted={submitted} padded={padded}"
    );
    assert!(
        submitted <= padded + values.len() as u64 * 4096,
        "one flush may rewrite its page at most once: submitted={submitted} padded={padded}"
    );
    assert!(
        file < values.len() as u64 * 4096,
        "packing beats one block per frame: file={file}"
    );
    let file_wa = file as f64 / value_bytes as f64;
    assert!(
        file_wa < 1.2,
        "packed file WA over 64 B..8 KiB is {file_wa:.3}, expected below 1.2"
    );
}

/// One seal-shape sample per sealed frame, with the member sum equal to the
/// values the frames carry. The frames carry fewer batches
/// than values, so a batch count cannot pass as the member count. A second
/// sample per packed frame would double `leased_seal_samples` and halve the
/// reported values per frame.
#[test]
fn seal_shape_samples_each_frame_once() {
    use crate::distributed::nvmeof::live_metrics::{FRAME_MEMBER_BUCKETS, LiveNvmeCounters};
    let fixture = Fixture::native_geometry();
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let mut client = fixture.writer();

    let before = client.live_counters().expect("live counters").counts();
    let mut expected_members = 0u64;
    let mut expected_batches = 0u64;
    let mut expected_buckets = [0u64; FRAME_MEMBER_BUCKETS];
    let mut sequence = 0u64;
    // (values, batches) per frame: 1/1, 2/2, 3/1 and 4/2. A duplicated
    // sample fails the sample count; a batch count recorded as the member
    // sum fails the sum and the mean.
    for (members, batch_count) in [(1u64, 1usize), (2, 2), (3, 1), (4, 2)] {
        let mut batches = Vec::with_capacity(batch_count);
        let mut remaining = members;
        for index in 0..batch_count {
            sequence += 1;
            let take = remaining.div_ceil((batch_count - index) as u64);
            remaining -= take;
            batches.push(batch_with_values(
                &fixture,
                &shape,
                &fixture.config.partition,
                sequence,
                take,
            ));
        }
        expected_members += members;
        expected_batches += u64::try_from(batch_count).expect("batch count fits");
        expected_buckets[LiveNvmeCounters::frame_member_bucket(members)] += 1;
        match client
            .submit_leased_group(1, batches, true)
            .expect("sealed frame")
        {
            LeasedSubmit::Submitted(_) => {}
            LeasedSubmit::Deferred(_) => {
                panic!("a {members}-value frame deferred with four free slots")
            }
        }
        let mut released = Vec::new();
        client
            .drain_leased_flights(&mut released)
            .expect("frame completes");
        assert_eq!(
            released.len(),
            1,
            "one frame releases per seal, got {}",
            released.len()
        );
    }
    assert_ne!(
        expected_batches, expected_members,
        "the frames must carry fewer batches than values"
    );
    let after = client.live_counters().expect("live counters").counts();
    let samples = after.leased_seal_samples - before.leased_seal_samples;
    let members = after.leased_seal_members - before.leased_seal_members;
    assert_eq!(samples, 4, "one seal sample per frame, got {samples}");
    assert_eq!(
        members, expected_members,
        "the member sum is the values sealed, got {members}"
    );
    let values_per_frame = members as f64 / samples as f64;
    let expected_per_frame = expected_members as f64 / 4.0;
    assert!(
        (values_per_frame - expected_per_frame).abs() < f64::EPSILON,
        "members per sample is {values_per_frame}, expected {expected_per_frame}"
    );
    for (bucket, expected) in expected_buckets.iter().enumerate() {
        let recorded =
            after.leased_frame_member_buckets[bucket] - before.leased_frame_member_buckets[bucket];
        assert_eq!(
            recorded, *expected,
            "member histogram bucket {bucket} disagrees"
        );
    }
    assert_eq!(
        after.leased_frame_batches - before.leased_frame_batches,
        expected_batches,
        "the batch histogram counts every sealed batch"
    );
}

/// One fixture batch rebuilt with `members` distinct-key puts, so one batch and
/// one frame value are different units.
fn batch_with_values(
    fixture: &Fixture,
    shape: &crate::key_shape::KeyShape,
    config: &crate::distributed::storage::PartitionConfig,
    sequence: u64,
    members: u64,
) -> CompleteBatch {
    let base = fixture.batch(sequence);
    let (keyspace, key) = base
        .mutations()
        .iter()
        .find_map(|mutation| match mutation {
            Mutation::Put { keyspace, key, .. } => Some((*keyspace, key.clone())),
            _ => None,
        })
        .expect("the fixture batch carries a put");
    let mutations = (0..members)
        .map(|index| {
            // The fixture shape fixes the key length, so replace the last byte
            // instead of appending: key0, key1, ... are distinct fixed-length
            // keys in one batch.
            let mut member_key = key.to_vec();
            let last = member_key.last_mut().expect("the fixture key is nonempty");
            *last = b'0' + u8::try_from(index).expect("member index fits a byte");
            Mutation::Put {
                keyspace,
                key: member_key.into(),
                value: vec![7u8; 32].into(),
            }
        })
        .collect();
    CompleteBatch::new(
        shape,
        base.id().database,
        base.version(),
        mutations,
        config.batch_limits,
    )
    .expect("multi-member batch")
}

fn submit_packed(
    client: &mut Client,
    fixture: &Fixture,
    sequence: u64,
    queue_empty: bool,
) -> LeasedSubmit {
    client
        .submit_leased_group(1, vec![fixture.batch(sequence)], queue_empty)
        .expect("packed submission")
}

/// A packed page write that returns `EIO` is rewritten from the command's own
/// submit buffer, page by page, and no later flush of that page starts until
/// the rewrite completes. A frame appended while the page write is in flight
/// must not reach the device through the rewrite: the retry carries the bytes
/// of the original command, not the newer page contents.
#[test]
fn pack_page_eio_is_rewritten_before_the_page_flushes_again() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;

    for sequence in 0..2 {
        assert!(
            matches!(
                submit_packed(&mut client, &fixture, sequence, false),
                LeasedSubmit::Submitted(_)
            ),
            "a queued frame is accepted without a flush"
        );
    }
    // The third submission flushes the page, and its first CQE reports `EIO`.
    // The result is transient: the page commands succeed.
    client.leased_test_fail_write_once(-libc::EIO);
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 2, true),
            LeasedSubmit::Submitted(_)
        ),
        "the page write is accepted"
    );
    let through = client.live_leased.packed.appended_end();
    let start = client.live_leased.packed.start;
    assert!(
        !through.is_multiple_of(4096),
        "the third frame ends inside its page"
    );
    assert!(
        !client.live_leased.packed.inflight.is_empty(),
        "the page write is in flight"
    );
    // A frame that fills the same page while the write is in flight stays in
    // the client buffer until its own flush.
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 3, false),
            LeasedSubmit::Submitted(_)
        ),
        "the queued frame does not need a flush"
    );
    // The page stays in flight (and unflushable) until its rewrite finishes:
    // a new write starts strictly above every in-flight write's page range, and
    // nothing is appended above this page yet.
    assert!(
        !client
            .live_leased
            .packed
            .can_flush(client.packed_page_inflight)
    );
    let mut released = Vec::new();
    let deadline = std::time::Instant::now() + PROGRESS_CAP;
    // Drive the failed page through its rewrite, stopping as soon as the first
    // three frames release. The completion pass queued the fourth frame's page
    // write only after the rewrite completed, so its bytes are not in the
    // rewrite inspected below.
    while released.len() < 3 {
        client
            .wait_leased_flights()
            .expect("the page write completes or its rewrite runs");
        assert!(
            std::time::Instant::now() < deadline,
            "the rewritten page did not complete"
        );
        client
            .progress_leased_flights(&mut released)
            .expect("the rewritten page is harvested");
    }
    assert_eq!(
        released.len(),
        3,
        "the two buffered frames and the third release once each"
    );
    assert_eq!(
        client.live_leased.packed.inflight.len(),
        1,
        "the completion pass submitted the queued frame's page write"
    );
    assert_eq!(
        client.live_leased.packed.written_end, through,
        "the durable frontier moves once, after the rewrite"
    );
    let counts = client.live_counters().expect("live counters").counts();
    assert_eq!(
        (
            counts.write_eio_retries,
            counts.write_eio_exhausted,
            counts.completed_write_ops,
        ),
        (1, 0, 1),
        "one rewrite, nothing exhausted, one completed page write"
    );
    let extent = &client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent")
        .lease
        .extent;
    let file = std::fs::File::open(&extent.segment.path).expect("open the owner WAL file");
    // The padding above the third frame's end belonged to the failed command
    // as zero bytes. The fourth frame's bytes sit there in the client buffer,
    // so a rewrite from live page contents would have written them now.
    let mut padding = vec![0u8; (packed::page_ceil(through) - through) as usize];
    file.read_exact_at(
        &mut padding,
        (start % extent.segment.bytes) + (through - start),
    )
    .expect("read the page padding");
    assert!(
        padding.iter().all(|byte| *byte == 0),
        "the rewrite wrote the original command's bytes, not the newer page"
    );
    let (bytes, file_start, end) = read_extent(&client);
    assert_eq!(
        end, through,
        "the page write covered exactly the three frames"
    );
    let parsed = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - file_start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        file_start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
    )
    .expect("scan the rewritten page");
    assert_eq!(parsed.frames.len(), 3, "the three frames parse in order");
    for placed in &parsed.frames {
        let offset = usize::try_from(placed.start - file_start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_frame(&fixture, placed.start, frame);
    }
    // The queued fourth frame's page write was submitted by the rewrite's
    // completion pass; the drain waits for it to finish.
    client
        .drain_leased_flights(&mut released)
        .expect("the queued frame's page completes after the rewrite");
    assert_eq!(released.len(), 4, "the fourth frame releases once");
    assert_eq!(
        client.live_leased.packed.written_end,
        client.live_leased.packed.appended_end(),
        "the next page write covers the queued frame"
    );
}

/// Submits one small frame into a resumed packed writer and settles it: the
/// frame is adopted and ends inside its page.
fn writer_with_an_adopted_tail(
    fixture: &Fixture,
    shape: &crate::key_shape::KeyShape,
    released: &mut Vec<(u64, super::Receipts)>,
) -> Client {
    let mut client = fixture.writer();
    client.leased_test_resume(true);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    let first = batch_with_value_len(fixture, shape, 0, 40);
    assert!(matches!(
        submit_packed_batch(&mut client, first, true),
        LeasedSubmit::Submitted(_)
    ));
    client
        .settle_leased_extent(released)
        .expect("the owner adopts the frame");
    client
}

/// The next write of the page of an adopted tail leaves the adopted bytes as
/// they are.
#[test]
fn a_page_write_leaves_the_adopted_tail_unchanged() {
    let fixture = Fixture::single_partition(1 << 20);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let mut released = Vec::new();
    let mut client = writer_with_an_adopted_tail(&fixture, &shape, &mut released);
    let (adopted, _, end) = read_extent(&client);
    assert!(end % 4096 != 0, "premise: the frame ends inside its page");
    let next = batch_with_value_len(&fixture, &shape, 1, 40);
    assert!(matches!(
        submit_packed_batch(&mut client, next, true),
        LeasedSubmit::Submitted(_)
    ));
    client
        .drain_leased_flights(&mut released)
        .expect("the page write completes");
    assert_eq!(
        read_extent(&client).0[..adopted.len()],
        adopted,
        "the page write changed adopted bytes"
    );
}

/// Frames that end inside the last page of an extent are followed by the tail
/// marker in that page. Without it recovery reads a zero header there and
/// drops the confirmed frames of the next extent.
#[test]
fn a_full_last_page_tail_recovers_the_next_extent() {
    let fixture = Fixture::single_partition(16 * 1024);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let mut client = fixture.writer();
    client.leased_test_resume(true);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    // Three frames reach the last page; the small fourth one gets a page write
    // that starts there.
    let batches: Vec<_> = [4100, 4100, 4100, 40, 4100]
        .into_iter()
        .zip(0..)
        .map(|(value_len, sequence)| batch_with_value_len(&fixture, &shape, sequence, value_len))
        .collect();
    let mut released = Vec::new();
    for batch in &batches[..4] {
        assert!(matches!(
            submit_packed_batch(&mut client, batch.clone(), true),
            LeasedSubmit::Submitted(_)
        ));
        client
            .drain_leased_flights(&mut released)
            .expect("the page write acknowledges its frame");
    }
    let current = client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent");
    let (cursor, extent) = (current.cursor(), &current.lease.extent);
    assert!(
        cursor % 4096 != 0 && packed::page_ceil(cursor) == extent.end,
        "premise: the frames end inside the last page: {cursor} of {}",
        extent.end
    );
    let page = packed::page_floor(cursor);
    let (path, at) = (extent.segment.path.clone(), page % extent.segment.bytes);

    let mut next = batches[4].clone();
    let mut submitted = false;
    for _ in 0..8 {
        match submit_packed_batch(&mut client, next.clone(), true) {
            LeasedSubmit::Submitted(_) => {
                submitted = true;
                break;
            }
            LeasedSubmit::Deferred(deferred) => {
                next = std::sync::Arc::unwrap_or_clone(
                    deferred.into_iter().next().expect("one batch"),
                );
                client
                    .drain_leased_flights(&mut released)
                    .expect("the deferred switch settles");
            }
        }
    }
    assert!(submitted, "the fifth frame crosses into the next extent");
    let file = std::fs::File::open(&path).expect("owner WAL file");
    let mut marked = vec![0; 4096];
    file.read_exact_at(&mut marked, at)
        .expect("the marker page");
    let header = usize::try_from(cursor - page).expect("inside the page");
    assert_eq!(
        &marked[header..header + 8],
        CrcFrame::skip_marker().as_ref(),
        "no marker at the cursor"
    );
    client
        .drain_leased_flights(&mut released)
        .expect("the fifth frame is written");
    assert_eq!(released.len(), 5, "every frame is confirmed");

    // The processes die and the owner persisted nothing: recover a copy of its
    // files. A seal by the running owner would cross the extent tail on its
    // in-memory state.
    drop(client);
    let image = tempdir::TempDir::new("packed-tail-image").expect("temp dir");
    for entry in std::fs::read_dir(path.parent().expect("stream directory")).expect("owner files") {
        let entry = entry.expect("directory entry");
        // The owner may still answer the dead client. A temporary file it
        // renamed meanwhile is absent from the image, as after a crash.
        match std::fs::copy(entry.path(), image.path().join(entry.file_name())) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("copy owner file {:?}: {error}", entry.path()),
        }
    }
    let log = PartitionLog::recover_live_sealed(
        image.path(),
        &fixture.config.partition,
        crate::distributed::tcp::tests::metrics(),
        || Ok(()),
    )
    .expect("recover the owner log");
    assert_eq!(log.receipt_count(), 5, "recovery dropped confirmed frames");
    for (batch, (_, durable)) in batches.iter().zip(&released) {
        let reference = batch
            .record_reference(durable[0].appended().address(), 0)
            .expect("record reference");
        assert_eq!(
            log.read_record(&reference).expect("recovered record"),
            batch.mutations()[0]
        );
    }
}

/// A page write the queue has no credit for waits for the write in flight
/// instead of failing, and a run longer than the queue budget goes out in
/// several writes.
#[test]
fn a_page_write_waits_for_queue_credit() {
    let fixture = Fixture::single_partition(1 << 20);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape");
    let mut client = fixture.writer();
    let config = client.live_config.as_mut().expect("a configured writer");
    // Room for one frame and one page write beside another, not for two page
    // writes.
    config.max_inflight_bytes = 16_000;
    config.io_timeout_ms = 60_000;
    let mut released = Vec::new();
    let first = batch_with_value_len(&fixture, &shape, 0, 40);
    assert!(matches!(
        submit_packed_batch(&mut client, first, true),
        LeasedSubmit::Submitted(_)
    ));
    for sequence in 1..4 {
        let batch = batch_with_value_len(&fixture, &shape, sequence, 3000);
        assert!(matches!(
            submit_packed_batch(&mut client, batch, false),
            LeasedSubmit::Submitted(_)
        ));
    }
    assert_eq!(
        client.leased_test_packed_inflight_len(),
        1,
        "premise: the first page write is still the only one"
    );
    client
        .drain_leased_flights(&mut released)
        .expect("the held pages are written");
    assert_eq!(released.len(), 4, "every frame is confirmed");
    scan_released_frames(&client, &fixture, 4);
}

/// Submit one arbitrary batch into the packed writer without draining it.
fn submit_packed_batch(
    client: &mut Client,
    batch: crate::distributed::codec::CompleteBatch,
    queue_empty: bool,
) -> LeasedSubmit {
    client
        .submit_leased_group(1, vec![batch], queue_empty)
        .expect("packed submission")
}

/// Scan the extent's released prefix and decode every packed frame in it.
fn scan_released_frames(client: &Client, fixture: &Fixture, expected: usize) {
    let (bytes, file_start, end) = read_extent(client);
    let parsed = packed::scan(
        |offset, out| {
            let local = usize::try_from(offset - file_start).expect("local offset");
            out.copy_from_slice(&bytes[local..local + out.len()]);
            Ok(())
        },
        file_start,
        end,
        end,
        1024 * 1024,
        usize::MAX,
    )
    .expect("scan the released packed prefix");
    assert_eq!(
        parsed.frames.len(),
        expected,
        "the released prefix holds every submitted frame"
    );
    for placed in &parsed.frames {
        let offset = usize::try_from(placed.start - file_start).expect("local offset");
        let frame = &bytes[offset..offset + placed.len as usize];
        decode_frame(fixture, placed.start, frame);
    }
}

/// Two frames larger than a page fill 1.5 pages each, so the second frame's
/// write starts above the first write's page range and both stay in flight.
fn two_frames_two_page_writes(fixture: &Fixture, client: &mut Client) -> Vec<(u64, u64)> {
    for sequence in 0..2 {
        assert!(
            matches!(
                submit_packed_batch(client, fixture.big_batch(sequence), true),
                LeasedSubmit::Submitted(_)
            ),
            "a large frame is accepted"
        );
    }
    let ranges: Vec<(u64, u64)> = client
        .live_leased
        .packed
        .inflight
        .iter()
        .map(|write| (write.start, write.end))
        .collect();
    assert_eq!(
        ranges.len(),
        2,
        "the default bound admits two distinct page writes at once"
    );
    ranges
}

/// A sub-page frame with a non-empty owner queue defers its page write;
/// the flush that later submits its bytes records one deferral wait, and the
/// wait is not counted twice.
#[test]
fn pack_mode_counts_accumulation_deferral_until_the_page_flushes() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    let before = client.live_counters().expect("live counters").counts();
    assert!(
        matches!(
            submit_packed_batch(&mut client, fixture.batch(1), false),
            LeasedSubmit::Submitted(_)
        ),
        "a small packed frame is accepted"
    );
    let deferred = client.live_counters().expect("live counters").counts();
    assert_eq!(
        deferred.leased_packed_page_deferrals, before.leased_packed_page_deferrals,
        "the deferral is resolved when the covering page write is submitted"
    );
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released)
        .expect("the drain flushes the open page");
    assert_eq!(released.len(), 1, "the deferred frame releases");
    let after = client.live_counters().expect("live counters").counts();
    assert_eq!(
        after.leased_packed_page_deferrals,
        before.leased_packed_page_deferrals + 1,
        "one sub-page frame was deferred by accumulation"
    );
    assert_eq!(
        after.leased_packed_page_overlap_waits, before.leased_packed_page_overlap_waits,
        "an accumulation deferral is not an overlap wait"
    );
}

/// With one page write already in flight, a second flush-due frame waits
/// for the overlap; the rewrite that submits its bytes records the wait once.
#[test]
fn pack_mode_counts_overlap_wait_when_a_page_write_is_in_flight() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    client.set_packed_page_inflight(1);
    let before = client.live_counters().expect("live counters").counts();
    assert!(
        matches!(
            submit_packed_batch(&mut client, fixture.big_batch(1), true),
            LeasedSubmit::Submitted(_)
        ),
        "the first large frame starts a page write"
    );
    assert!(
        matches!(
            submit_packed_batch(&mut client, fixture.big_batch(2), true),
            LeasedSubmit::Submitted(_)
        ),
        "the second frame is accepted while the first page write is in flight"
    );
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released)
        .expect("the overlapped page writes complete and release both frames");
    assert_eq!(released.len(), 2, "both frames release");
    let after = client.live_counters().expect("live counters").counts();
    assert_eq!(
        after.leased_packed_page_overlap_waits,
        before.leased_packed_page_overlap_waits + 1,
        "one flush-due frame was blocked by the in-flight page-write bound"
    );
    assert_eq!(
        after.leased_packed_page_deferrals, before.leased_packed_page_deferrals,
        "an overlap wait is not an accumulation deferral"
    );
}

/// Completion wakeup: the frame blocked behind an in-flight page write is
/// submitted by the progress pass that harvests that write's CQE, with no
/// further worker turn or flush trigger.
#[test]
fn pack_mode_flushes_overlap_wait_on_page_completion() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    client.set_packed_page_inflight(1);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    let before = client.live_counters().expect("live counters").counts();
    assert!(
        matches!(
            submit_packed_batch(&mut client, fixture.big_batch(1), true),
            LeasedSubmit::Submitted(_)
        ),
        "the first large frame starts one page write"
    );
    assert!(
        matches!(
            submit_packed_batch(&mut client, fixture.big_batch(2), true),
            LeasedSubmit::Submitted(_)
        ),
        "the second frame is accepted while the first page write is in flight"
    );
    assert_eq!(
        client.live_leased.packed.inflight.len(),
        1,
        "the page-write bound holds the second frame"
    );
    assert_eq!(
        client.live_leased.packed_waits.len(),
        1,
        "the second frame waits for the first page write to finish"
    );
    assert!(
        !client
            .live_leased
            .packed
            .can_flush(client.packed_page_inflight),
        "the second page cannot be flushed while the bound is full"
    );
    // Make the first page write's CQE available without harvesting it. The
    // progress pass below must then harvest the CQE and submit the blocked
    // rewrite itself, with no intervening worker turn or flush call. A single
    // wait may return at its clamp before the CQE posts, so wait until the
    // completion is actually ready.
    let deadline = std::time::Instant::now() + PROGRESS_CAP;
    while !client.leased_completion_ready() {
        client
            .wait_leased_flights()
            .expect("the first page write completes");
        assert!(
            std::time::Instant::now() < deadline,
            "the first page write did not complete"
        );
    }
    assert_eq!(
        client.live_leased.packed_waits.len(),
        1,
        "waiting does not flush the blocked rewrite"
    );
    let mut released = Vec::new();
    client
        .progress_leased_flights(&mut released)
        .expect("the first page write completes");
    let after = client.live_counters().expect("live counters").counts();
    assert_eq!(
        after.leased_pages,
        before.leased_pages + 2,
        "one progress pass submits both page writes: the first frame and the blocked rewrite"
    );
    assert_eq!(
        client.live_leased.packed.inflight.len(),
        1,
        "the blocked frame's page write was submitted in the same progress pass"
    );
    assert!(
        client.live_leased.packed_waits.is_empty(),
        "the overlap wait resolved when the completed page triggered the rewrite"
    );
    assert_eq!(
        after.leased_packed_page_overlap_waits,
        before.leased_packed_page_overlap_waits + 1,
        "the blocked frame records exactly one overlap wait"
    );
    client
        .drain_leased_flights(&mut released)
        .expect("the rewrite completes");
    assert_eq!(released.len(), 2, "both frames release once");
}

#[test]
fn pack_mode_overlaps_a_fresh_page_and_releases_only_when_covered() {
    // A write of a fresh page may be in flight while an older page's rewrite is.
    // The frame that crosses from the older page into the fresh one is released
    // only when both writes landed.
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();

    let before = client.live_counters().expect("live counters").counts();
    let ranges = two_frames_two_page_writes(&fixture, &mut client);
    for &(start, end) in &ranges {
        assert!(
            start.is_multiple_of(4096) && end.is_multiple_of(4096) && end > start,
            "a packed page write is a whole page range: [{start}, {end})"
        );
    }
    assert!(
        ranges[0].1 <= ranges[1].0 || ranges[1].1 <= ranges[0].0,
        "two in-flight packed writes share no page: {ranges:?}"
    );
    assert!(
        !client
            .live_leased
            .packed
            .covers(0, client.live_leased.packed.appended_end()),
        "neither frame is written until both overlapping writes landed"
    );
    let mut released = Vec::new();
    client
        .drain_leased_flights(&mut released)
        .expect("overlapped packed pages complete");
    let after = client.live_counters().expect("live counters").counts();
    assert_eq!(
        released.len(),
        2,
        "both frames release once their bytes are covered"
    );
    assert!(
        after.leased_packed_overlapped_writes > before.leased_packed_overlapped_writes,
        "the overlapped page write is counted as evidence"
    );
    assert!(
        client.live_leased.packed.inflight.is_empty(),
        "no page write is left in flight"
    );
    scan_released_frames(&client, &fixture, 2);
}

#[test]
fn pack_extent_settle_writes_every_in_flight_page_before_adopting() {
    // Rule 5: the extent switch settles every in-flight packed write before it
    // declares the prefix, so the owner never scans a page still owed.
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();

    two_frames_two_page_writes(&fixture, &mut client);
    let mut released = Vec::new();
    client
        .settle_leased_extent(&mut released)
        .expect("the extent settles with two page writes in flight");
    assert_eq!(released.len(), 2, "both frames release before the settle");
    assert!(
        client.live_leased.packed.inflight.is_empty(),
        "the settle leaves no packed write in flight"
    );
    scan_released_frames(&client, &fixture, 2);
}

#[test]
fn pack_extent_switch_waits_until_every_page_write_completed() {
    // The switch retires the grant and rebinds the queue, so it must not run
    // while a page write still owns DMA or while appended bytes are unwritten:
    // its tail marker would sit above a hole the owner cannot scan.
    let fixture = Fixture::new(16 * 1024);
    let mut client = fixture.writer();

    let mut released = Vec::new();
    let mut switched = 0usize;
    for sequence in 0..8u64 {
        let mut batch = fixture.big_batch(sequence);
        loop {
            match client
                .submit_leased_group(1, vec![batch], true)
                .expect("packed submission")
            {
                LeasedSubmit::Submitted(_) => break,
                LeasedSubmit::Deferred(deferred) => {
                    assert_eq!(deferred.len(), 1, "the deferred group is returned whole");
                    batch = std::sync::Arc::unwrap_or_clone(
                        deferred.into_iter().next().expect("one batch"),
                    );
                    client
                        .drain_leased_flights(&mut released)
                        .expect("the deferred switch settles the packed page");
                    client
                        .wait_closing_extent(true)
                        .expect("the switch closes the settled extent");
                    switched += 1;
                    assert!(
                        client.live_leased.packed.inflight.is_empty()
                            && client.live_leased.packed.appended_end()
                                <= client.live_leased.packed.written_end,
                        "the deferred turn wrote every packed byte before the switch: \
                         inflight={} appended={} written={}",
                        client.live_leased.packed.inflight.len(),
                        client.live_leased.packed.appended_end(),
                        client.live_leased.packed.written_end,
                    );
                }
            }
        }
        assert!(
            client.live_leased.current.as_ref().is_some_and(|current| {
                client
                    .live_writer
                    .as_ref()
                    .is_some_and(|writer| writer.matches(&current.lease.binding))
            }),
            "a submission always leaves the queue bound to its extent"
        );
    }
    assert!(switched > 0, "the frames crossed at least one extent");
    client
        .drain_leased_flights(&mut released)
        .expect("the last extent drains");
    assert_eq!(
        released.len(),
        8,
        "every frame releases exactly once across the switch"
    );
}

#[test]
fn pack_close_waits_for_an_in_flight_frame_before_writing_its_marker() {
    // The packed recovery scan accepts a skip marker above the persisted root
    // because the extent close drained every earlier frame before writing it.
    // Hold the only frame's completion, call the control close, and prove the
    // close waits for that flight and writes no marker.
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 200;
    // Hold the page write that carries the frame.
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    assert!(
        matches!(
            submit_packed(&mut client, &fixture, 0, true),
            LeasedSubmit::Submitted(_)
        ),
        "the held page write must be in flight"
    );
    assert!(
        !client.live_leased.packed.inflight.is_empty(),
        "premise: the packed page write has not completed"
    );
    let current = client
        .live_leased
        .current
        .as_ref()
        .expect("a leased extent");
    let cursor = current.cursor();
    let extent = current.lease.extent.clone();
    let marker = crate::distributed::group::packed::page_ceil(cursor);
    let mut released = Vec::new();
    let started = std::time::Instant::now();
    let result = client.close_leased_extent_for_control(&mut released);
    let waited = started.elapsed();
    assert!(
        result.is_err(),
        "an in-flight frame that misses its deadline fails the close: {result:?}"
    );
    assert!(
        waited >= std::time::Duration::from_millis(150),
        "the close must wait for the in-flight frame: {waited:?}"
    );
    let file = std::fs::File::open(&extent.segment.path).expect("open the owner WAL");
    let mut marker_bytes = [0u8; 8];
    file.read_exact_at(&mut marker_bytes, marker % extent.segment.bytes)
        .expect("read the marker position");
    assert_ne!(
        marker_bytes,
        CrcFrame::skip_marker().as_ref(),
        "the close wrote a marker while the earlier frame was still in flight"
    );
    let counts = client.live_counters().expect("live counters").counts();
    assert_eq!(
        counts.leased_skip_markers, 0,
        "a refused close must not count a skip marker"
    );
    client.leased_test_release_held();
    drop(client);
}

#[test]
fn pack_rollover_refuses_a_frame_that_still_fits_until_the_switch_runs() {
    // Once the rollover is decided the grant must take no new bytes, or the
    // settle predicate would move while the switch waits for it. A frame that
    // would still fit must therefore either defer or land in the next grant;
    // it must never append to the closing one.
    let fixture = Fixture::new(16 * 1024);
    let mut client = fixture.writer();

    let mut released = Vec::new();
    let mut deferred_once = false;
    for sequence in 0..8u64 {
        match client
            .submit_leased_group(1, vec![fixture.big_batch(sequence)], true)
            .expect("packed submission")
        {
            LeasedSubmit::Submitted(_) => {}
            LeasedSubmit::Deferred(deferred) => {
                deferred_once = true;
                assert_eq!(deferred.len(), 1, "the deferred group is returned whole");
                let (token, appended) = client
                    .live_leased
                    .current
                    .as_ref()
                    .map(|current| (current.lease.extent.token, current.cursor()))
                    .expect("a closing grant");
                assert!(
                    client
                        .live_leased
                        .current
                        .as_ref()
                        .is_some_and(|current| current.rollover),
                    "the deferred turn decided the rollover"
                );
                // A frame of one 32-byte value is small and would still fit.
                match client
                    .submit_leased_group(1, vec![fixture.batch(1000 + sequence)], true)
                    .expect("small packed submission")
                {
                    LeasedSubmit::Deferred(_) => {
                        let current = client.live_leased.current.as_ref().expect("grant");
                        assert_eq!(
                            (current.lease.extent.token, current.cursor()),
                            (token, appended),
                            "the refused frame appended no byte to the closing grant"
                        );
                    }
                    LeasedSubmit::Submitted(_) => {
                        let current = client.live_leased.current.as_ref().expect("grant");
                        assert_ne!(
                            current.lease.extent.token, token,
                            "a submitted frame must not land in the closing grant"
                        );
                    }
                }
                client
                    .drain_leased_flights(&mut released)
                    .expect("the deferred switch settles");
                client
                    .wait_closing_extent(true)
                    .expect("the switch closes the settled extent");
            }
        }
    }
    assert!(deferred_once, "the frames crossed an extent");
    client
        .drain_leased_flights(&mut released)
        .expect("the last extent drains");
}

#[test]
fn pack_continuous_appends_settle_a_rollover_and_land_in_the_next_extent() {
    // The worker keeps offering frames while the rollover is pending. Every
    // turn flushes and defers, and the switch runs once the page writes in
    // flight complete: no livelock, and every frame lands in order.
    let fixture = Fixture::new(16 * 1024);
    let mut client = fixture.writer();

    let mut released = Vec::new();
    let mut switches = 0usize;
    let first_extent = client
        .live_leased
        .current
        .as_ref()
        .map(|current| current.lease.extent.start);
    for sequence in 0..48u64 {
        // Frames larger than half a page fill an extent in three frames, so the
        // appends cross several rollovers inside this loop.
        let mut batch = fixture.big_batch(10_000 + sequence);
        let mut turns = 0usize;
        loop {
            turns += 1;
            assert!(
                turns < 64,
                "the rollover did not settle within bounded turns"
            );
            match client
                .submit_leased_group(1, vec![batch], false)
                .expect("packed submission")
            {
                LeasedSubmit::Submitted(_) => break,
                LeasedSubmit::Deferred(deferred) => {
                    batch = std::sync::Arc::unwrap_or_clone(
                        deferred.into_iter().next().expect("one batch"),
                    );
                    client
                        .drain_leased_flights(&mut released)
                        .expect("the deferred turn settles");
                    client
                        .wait_closing_extent(true)
                        .expect("the switch completes");
                    switches += 1;
                }
            }
        }
    }
    assert!(switches > 0, "the appends crossed at least one extent");
    let last_extent = client
        .live_leased
        .current
        .as_ref()
        .map(|current| current.lease.extent.start);
    assert!(
        last_extent > first_extent,
        "the frames advanced past the first grant"
    );
    client
        .drain_leased_flights(&mut released)
        .expect("the last extent drains");
    assert_eq!(released.len(), 48, "every frame releases exactly once");
    // Version order proves every frame landed in reservation order across the
    // switch: no frame was appended behind the retired grant. Confirmation
    // releases frames independently, so sort by version before checking offsets.
    let mut frames: Vec<(u64, u64)> = released
        .iter()
        .map(|(_, receipts)| {
            let appended = receipts[0].appended();
            (appended.version().sequence, appended.address().offset)
        })
        .collect();
    frames.sort_unstable_by_key(|frame| frame.0);
    assert_eq!(
        frames.iter().map(|frame| frame.0).collect::<Vec<_>>(),
        (10_000..10_048).collect::<Vec<_>>(),
        "every submitted version releases once"
    );
    assert!(
        frames.windows(2).all(|pair| pair[0].1 < pair[1].1),
        "receipt offsets ascend by version across the rollover: {frames:?}"
    );
}
