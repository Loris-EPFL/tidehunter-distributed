use super::*;

impl LiveConnectionRegistry {
    /// Every durable intent, in stable path order so a multi-intent registry
    /// reconciles deterministically.
    pub(super) fn intents(&self) -> io::Result<Vec<(PathBuf, Intent)>> {
        let mut intents = Vec::new();
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let intent: Intent = serde_json::from_slice(&std::fs::read(&path)?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            intents.push((path, intent));
        }
        intents.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(intents)
    }

    /// Every intent recorded for one controller identity.
    pub(super) fn identity_intents(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<Vec<(PathBuf, Intent)>> {
        Ok(self
            .intents()?
            .into_iter()
            .filter(|(_, intent)| {
                intent.target.nqn == target.nqn
                    && intent.host_nqn == host_nqn
                    && intent.host_id == host_id
            })
            .collect())
    }

    /// Whether this identity's durable intent records the owner incarnation
    /// the caller now sees. A different or unknown one returns false.
    pub(in super::super) fn intent_matches_owner(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        current: Option<[u8; 16]>,
    ) -> io::Result<bool> {
        let recorded = self
            .identity_intents(target, host_nqn, host_id)?
            .into_iter()
            .next()
            .and_then(|(_, intent)| intent.owner_incarnation);
        Ok(matches!((recorded, current), (Some(recorded), Some(current)) if recorded == current))
    }

    /// Whether this registry instance published `path`.
    pub(super) fn own_intent(&self, path: &Path) -> bool {
        self.inner
            .own_intents
            .lock()
            .is_ok_and(|own| own.contains(path))
    }

    pub(super) fn remember_own_intent(&self, path: &Path) {
        if let Ok(mut own) = self.inner.own_intents.lock() {
            own.insert(path.to_owned());
        }
    }

    pub(super) fn forget_own_intent(&self, path: &Path) {
        if let Ok(mut own) = self.inner.own_intents.lock() {
            own.remove(path);
        }
    }

    pub(super) fn remember_adopted_intent(&self, path: &Path) {
        if let Ok(mut adopted) = self.inner.adopted_intents.lock() {
            adopted.insert(path.to_owned());
        }
    }

    pub(super) fn forget_adopted_intent(&self, path: &Path) {
        if let Ok(mut adopted) = self.inner.adopted_intents.lock() {
            adopted.remove(path);
        }
    }

    pub(super) fn adopted_intent(&self, path: &Path) -> bool {
        self.inner
            .adopted_intents
            .lock()
            .is_ok_and(|adopted| adopted.contains(path))
    }

    pub(super) fn forget_kept_adopt_intent(&self, path: &Path) {
        if let Ok(mut kept) = self.inner.kept_adopt_intents.lock() {
            kept.remove(path);
        }
    }

    pub(in super::super) fn remove_intent(&self, path: &Path) -> io::Result<()> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        self.remove_intent_locked(path)
    }

    pub(super) fn remove_intent_locked(&self, path: &Path) -> io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        self.forget_own_intent(path);
        self.forget_adopted_intent(path);
        self.forget_kept_adopt_intent(path);
        if let Err(error) = File::open(&self.inner.directory).and_then(|dir| dir.sync_all()) {
            self.inner.uncertain.store(true, Ordering::Release);
            return Err(error);
        }
        Ok(())
    }

    /// A fabrics connect write failed definitively: when sysfs proves no
    /// controller exists for this subsystem and host identity, resolve the
    /// durable intent to absent so the pool clears its entry and the caller
    /// may retry. Any matching controller, unreadable sysfs or a registry
    /// problem is ambiguous: the intent stays quarantined.
    pub(in super::super) fn resolve_definitive_connect_failure(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> io::Result<bool> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        if self.has_identity_controller(target, host_nqn, host_id)? {
            return Ok(false);
        }
        for (path, _) in self.identity_intents(target, host_nqn, host_id)? {
            self.remove_intent_locked(&path)?;
        }
        Ok(true)
    }

    pub(in super::super) fn reserve(&self, intent: &Intent) -> io::Result<PathBuf> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            if entry.path().extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let previous: Intent = serde_json::from_slice(&std::fs::read(entry.path())?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if previous.target.nqn == intent.target.nqn && previous.host_nqn == intent.host_nqn {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "connection intent remains active or quarantined",
                ));
            }
        }
        let path = self.write_intent(intent)?;
        self.remember_own_intent(&path);
        Ok(path)
    }

    /// Publish one complete intent atomically. Recovery ignores abandoned
    /// temporary files.
    pub(in super::super) fn write_intent(&self, intent: &Intent) -> io::Result<PathBuf> {
        let mut nonce = [0u8; 16];
        File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        let nonce = uuid_string(nonce);
        let path = self.inner.directory.join(format!("{nonce}.json"));
        let temporary = self.inner.directory.join(format!("{nonce}.tmp"));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, intent).map_err(io::Error::other)?;
        file.sync_all()?;
        std::fs::hard_link(&temporary, &path)?;
        std::fs::remove_file(&temporary)?;
        File::open(&self.inner.directory)?.sync_all()?;
        Ok(path)
    }

    pub(crate) fn has_intent(&self, nqn: &str, host_nqn: &str) -> io::Result<bool> {
        let _guard = self
            .inner
            .admission
            .lock()
            .map_err(|_| invalid("registry lock poisoned"))?;
        if self.inner.uncertain.load(Ordering::Acquire) {
            return Err(invalid("registry durability is uncertain"));
        }
        for entry in std::fs::read_dir(&self.inner.directory)? {
            let entry = entry?;
            if entry.path().extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let intent: Intent = serde_json::from_slice(&std::fs::read(entry.path())?)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if intent.target.nqn == nqn && intent.host_nqn == host_nqn {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
