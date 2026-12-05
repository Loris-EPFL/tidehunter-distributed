//! Bench and test hooks of the inline read path. Production code never calls
//! them: the module is compiled only under `cfg(test)`.

use super::*;

pub(in crate::distributed::remote_db) struct BenchIdleLiveLane(mpsc::SyncSender<()>);

impl Drop for BenchIdleLiveLane {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

pub(in crate::distributed::remote_db) struct BenchHeldCompletion(Option<mpsc::SyncSender<()>>);

impl BenchHeldCompletion {
    /// Let the held terminal completion publish. Every exit path releases it,
    /// so a failing assertion cannot strand the lane worker.
    pub(in crate::distributed::remote_db) fn release(mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.try_send(());
        }
    }
}

impl Drop for BenchHeldCompletion {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.try_send(());
        }
    }
}

impl ReadService {
    /// Hold the next terminal completion after its result is stored and before
    /// its slot retires. Returns the notice it sends and the release handle.
    pub(in crate::distributed::remote_db) fn bench_hold_completion(
        &self,
    ) -> (mpsc::Receiver<()>, BenchHeldCompletion) {
        let (entered, held) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        *self.state.completion_pause.lock() = Some((entered, resume));
        (held, BenchHeldCompletion(Some(release)))
    }

    /// Park one lane's worker outside the driver lock before installing a
    /// cached fixture grant. `lane` is the lane's global index
    /// (`owner * read_lanes + lane`), so 0 is the first lane of the first
    /// owner.
    pub(in crate::distributed::remote_db) fn bench_park_live_lane(
        &self,
        lane: usize,
    ) -> BenchIdleLiveLane {
        let (entered, waiting) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        let parked = BenchIdleLiveLane(release);
        *self.state.reactor_pause[lane].lock() = Some((entered, resume));
        waiting.recv_timeout(self.timeout).unwrap();
        parked
    }

    /// Pause the next control turn of one lane after it publishes its hold.
    /// Returns the notice it sends and the release handle.
    pub(in crate::distributed::remote_db) fn bench_pause_control_turn(
        &self,
        node: usize,
        lane: usize,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let lanes = self.lanes[node].read();
        lanes[lane].control_turn.pause()
    }

    /// Whether one lane has published a control turn (it is inside, or about
    /// to take its driver for, a close, a drain or an eviction).
    pub(in crate::distributed::remote_db) fn bench_control_turn_held(
        &self,
        node: usize,
        lane: usize,
    ) -> bool {
        let lanes = self.lanes[node].read();
        lanes[lane].control_turn.held()
    }

    /// Run `hook` with the lane's cache in its lending slot, waiting for the
    /// current owner to publish it back.
    ///
    /// The lane worker owns the cache for its whole turn and publishes it from
    /// `CacheOwner::drop`. A drain's completion reply is sent before that
    /// publication, so a harness that runs right after
    /// `pause_live_for_retirement` can find the slot empty even though the
    /// drain has completed. Wait for the owner's `driver_changed` publication
    /// instead of assuming the slot still holds the cache. The wait is bounded
    /// by the read timeout, so a lost owner fails here instead of hanging the
    /// suite.
    fn with_lending_cache<R>(
        &self,
        lane: &Lane,
        hook: impl FnOnce(&mut crate::distributed::tcp::live_read::LiveReadCache) -> R,
    ) -> R {
        let deadline = Instant::now() + self.timeout;
        let mut slot = lane.driver.lock();
        loop {
            if let Some(cache) = slot.live_cache.as_mut() {
                return hook(cache);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "the lane did not return its cache to the lending slot within {:?}",
                self.timeout
            );
            let _ = lane.driver_changed.wait_for(&mut slot, remaining);
        }
    }

    pub(in crate::distributed::remote_db) fn bench_install_owner_local(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        position: VersionPosition,
    ) {
        let lanes = self.lanes[0].read();
        self.with_lending_cache(&lanes[0], |cache| {
            crate::distributed::tcp::live_read::tests::install_owner_local(cache, node, position);
        });
    }

    /// Bound after which an idle lane releases the owner pins no grant serves.
    /// A test cannot wait `LANE_PIN_IDLE_RELEASE`.
    pub(in crate::distributed::remote_db) fn bench_set_pin_idle_release(
        &self,
        lane: usize,
        bound: Option<Duration>,
    ) {
        let lanes = self.lanes[0].read();
        self.with_lending_cache(&lanes[lane], |cache| cache.set_pin_idle_release(bound));
    }

    /// Point one lane's captured inline counters at the metrics its client
    /// adopted after the lane was built. A harness installs its fixture metrics
    /// on the clients; the lane captured the open's counters at construction,
    /// so an inline read would otherwise fold its grant stats elsewhere. The
    /// client guard is released before the driver is taken.
    pub(in crate::distributed::remote_db) fn bench_adopt_lane_counters(
        &self,
        node: usize,
        lane: usize,
    ) {
        let lanes = self.lanes[node].read();
        let lane = &lanes[lane];
        let counters = lane.client.lock().read_lane_context().0;
        self.with_lending_cache(lane, |cache| cache.set_lane_counters(counters));
    }

    /// Register the fixture namespace of the permanent per-owner export that
    /// serves `position`, so the lane's `open_permanent` connects the owner's
    /// WAL file instead of a kernel controller. The lane must be parked so its
    /// cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_register_permanent_local(
        &self,
        node: usize,
        position: VersionPosition,
        path: &std::path::Path,
    ) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let driver = lane.driver.lock();
        assert!(
            driver.live_cache.is_some(),
            "the parked lane owns its cache"
        );
        let client = lane.client.lock();
        crate::distributed::tcp::live_read::tests::register_permanent_local(
            &client, &position, path,
        );
        drop(client);
    }

    /// Install the owner's local WAL grant for `position` with a pooled
    /// controller lease and register its fixture namespace. The lane must be
    /// parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_install_owner_local_leased(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        position: VersionPosition,
    ) -> bool {
        self.bench_install_owner_local_leased_on(
            node,
            0,
            position,
            crate::distributed::tcp::live_read::tests::OWNER_LOCAL_PIN,
        )
    }

    /// [`Self::bench_install_owner_local_leased`] on one lane of owner 0, with
    /// an explicit owner pin token: the inventory keeps one pin per token, so
    /// two lanes of one owner need two. The lane must be parked.
    pub(in crate::distributed::remote_db) fn bench_install_owner_local_leased_on(
        &self,
        node: &crate::distributed::tcp::StorageNode,
        lane: usize,
        position: VersionPosition,
        token: [u8; 16],
    ) -> bool {
        let lanes = self.lanes[0].read();
        let lane = &lanes[lane];
        let mut driver = lane.driver.lock();
        let client = lane.client.lock();
        let cache = driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache");
        crate::distributed::tcp::live_read::tests::install_owner_local_leased(
            cache, &client, node, position, token,
        )
    }

    /// Arm the next completion of the cached grant's inline queue as a short
    /// read of a controller the probe reports gone. The lane must be parked.
    pub(in crate::distributed::remote_db) fn bench_arm_inline_short_read_loss(
        &self,
        node: usize,
        position: &VersionPosition,
    ) -> bool {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let mut driver = lane.driver.lock();
        let cache = driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache");
        crate::distributed::tcp::live_read::tests::arm_inline_short_read_loss(cache, position)
    }

    /// Arm the next grant this lane opens so its read completes short, with
    /// `lost` as the controller probe's verdict.
    pub(in crate::distributed::remote_db) fn bench_arm_short_read_after_open(
        &self,
        node: usize,
        lost: bool,
    ) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[node];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .arm_short_read_after_open(lost);
    }

    /// Hold the completion of the given inline request ids in the cached
    /// grant's ring, so a test can observe an outstanding flight with no CQE
    /// harvested. The lane must be parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_hold_inline_completions(&self, ids: &[u64]) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .hold_inline_completions(ids);
    }

    /// The id the next inline submission of lane 0 takes.
    pub(in crate::distributed::remote_db) fn bench_next_inline_id(&self) -> u64 {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .next_inline_id()
    }

    /// Release completions held by `bench_hold_inline_completions` and wake
    /// the lane, so a leader sleeping on the ring event observes the release.
    /// A held completion was already retired in the kernel, so the release
    /// itself makes no descriptor readable.
    pub(in crate::distributed::remote_db) fn bench_release_inline_held(&self) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        // The cache can be lent to an inline turn between two reap passes:
        // take the ring-owner token instead of assuming the slot still holds
        // it. The try is bounded so a wrong assumption fails loudly here; a
        // parking acquire would hang the suite through `Case`'s stop.
        let deadline = std::time::Instant::now() + self.timeout;
        let mut owner = loop {
            if let Some(owner) = CacheOwner::try_acquire(lane) {
                break owner;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no owner returned the ring token within {:?}",
                self.timeout
            );
            std::thread::yield_now();
        };
        if let Some(cache) = owner.cache() {
            cache.release_inline_held();
        }
    }

    /// Park the next inline waiter that claims the follower role, after the
    /// driver lock is released. Returns (entered, resume). The epoch of the
    /// role claim is taken before this point.
    pub(in crate::distributed::remote_db) fn bench_pause_inline_follower(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.state.inline_follower_pause.lock() = Some((entered, released));
        (parked, resume)
    }

    /// Override the follower wake slice of lane 0's cache.
    pub(in crate::distributed::remote_db) fn bench_set_inline_wake_slice(&self, slice: Duration) {
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .set_inline_wake_slice(Some(slice));
    }

    /// Arm a submission barrier for the next inline flights of lane 0, so a
    /// test can hold exactly `count` flights in flight at once. The lane must
    /// be parked so its cache is in the driver.
    pub(in crate::distributed::remote_db) fn bench_arm_inline_barrier(
        &self,
        count: usize,
    ) -> std::sync::Arc<std::sync::Barrier> {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(count));
        let lanes = self.lanes[0].read();
        let lane = &lanes[0];
        let mut driver = lane.driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the parked lane owns its cache")
            .set_inline_submit_barrier(Some(std::sync::Arc::clone(&barrier)));
        barrier
    }
}
