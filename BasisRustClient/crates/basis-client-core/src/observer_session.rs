//! One measurement session survives client replacement. Nonowners avoid the mutex.
use crate::client::BasisClient;
use crate::observer::AvatarObserver;
use crate::population::ManagedClients;
use crate::shutdown::Shutdown;
use anyhow::{ensure, Context, Result};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    MutexGuard,
};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use tokio::time;

type OwnerKey = (usize, i64);

#[derive(Debug)]
pub(super) struct ObserverState {
    pub(super) observer: AvatarObserver,
    pub(super) owner: Option<OwnerKey>,
    ever_owned: bool,
    last_packet_at: Option<Instant>,
    warmup_id: Option<(PathBuf, u16)>,
}

impl ObserverState {
    fn capture_started(&self) -> bool {
        self.observer.window_started_at.is_some()
            || self
                .observer
                .start_marker_path
                .as_deref()
                .is_none_or(Path::exists)
    }

    fn withdraw_warmup_id(&mut self) {
        let Some((path, id)) = &self.warmup_id else {
            return;
        };
        // The server can latch the file before the publisher wakes up. Remove
        // a departing owner's ID under the election lock during warmup only.
        if self.capture_started() {
            return;
        }
        if let Err(error) = remove_observer_id(path, Some(*id)) {
            tracing::warn!(path = %path.display(), %error, "failed to withdraw warmup observer ID");
        }
        self.warmup_id = None;
    }
}

#[derive(Debug)]
pub(super) struct ObserverSession {
    state: StdMutex<ObserverState>,
    owner_index: AtomicUsize,
    disabled: AtomicBool,
    epoch: Instant,
    last_packet_millis: AtomicU64,
    owner_changed: Notify,
}

impl ObserverSession {
    // Longer than the existing five-second idle heartbeat; control traffic also renews it.
    pub(super) const LEASE_TIMEOUT: Duration = Duration::from_secs(6);

    pub(super) fn new(observer: AvatarObserver) -> Self {
        Self {
            state: StdMutex::new(ObserverState {
                observer,
                owner: None,
                ever_owned: false,
                last_packet_at: None,
                warmup_id: None,
            }),
            owner_index: AtomicUsize::new(0),
            disabled: AtomicBool::new(false),
            epoch: Instant::now(),
            last_packet_millis: AtomicU64::new(0),
            owner_changed: Notify::new(),
        }
    }

    async fn elected_id(&self, clients: &Mutex<Vec<Arc<BasisClient>>>) -> Option<(OwnerKey, u16)> {
        let key = {
            let state = self.lock()?;
            if state.warmup_id.is_some() {
                return None;
            }
            state.owner?
        };
        // A reconnect can replace a dense slot while we wait for the peer ID.
        let client = clients.lock().await.get(key.0)?.clone();
        if client.transport.connect_time != key.1 {
            return None;
        }
        Some((key, client.remote_peer_id().await?))
    }

    /// Follow elections during warmup. The server latches the first ID it sees
    /// after the marker, so keep that ID even if the observer later fails over.
    pub(super) async fn publish_id(
        self: Arc<Self>,
        clients: ManagedClients,
        path: PathBuf,
        shutdown: Shutdown,
    ) -> Result<()> {
        let cancelled = shutdown.cancelled();
        tokio::pin!(cancelled);
        let mut deadline = None;
        while !shutdown.is_requested() {
            let elected = self.elected_id(&clients).await;
            {
                let Some(mut state) = self.lock() else {
                    break;
                };
                if deadline.is_none() && state.capture_started() {
                    if state.warmup_id.take().is_some() {
                        break;
                    }
                    deadline = Some(time::Instant::now() + state.observer.window_duration);
                }
                if deadline.is_some_and(|end| time::Instant::now() >= end) {
                    break;
                }
                // Commit under the same lock as release and lease takeover, and
                // discard a stale sample if the owner changed across the await.
                if let Some((_, id)) = elected.filter(|(key, _)| state.owner == Some(*key)) {
                    write_observer_id(&path, id)
                        .with_context(|| format!("publishing observer ID {}", path.display()))?;
                    if deadline.is_some() {
                        break;
                    }
                    state.warmup_id = Some((path.clone(), id));
                }
            }
            // Also retry a claim that preceded publication of the replacement
            // client in the population, and check for the external marker.
            tokio::select! {
                _ = &mut cancelled => break,
                _ = self.owner_changed.notified() => {}
                _ = time::sleep(Duration::from_millis(10)) => {}
            }
        }
        Ok(())
    }

    pub(super) fn lock(&self) -> Option<MutexGuard<'_, ObserverState>> {
        if self.disabled.load(Ordering::Acquire) {
            return None;
        }
        match self.state.lock() {
            Ok(state) => Some(state),
            Err(_) => {
                // Partial measurement mutation cannot be trusted. Retain poison and disable
                // collection/reporting instead of exporting plausible but corrupt statistics.
                if !self.disabled.swap(true, Ordering::AcqRel) {
                    tracing::warn!(
                        "avatar observer mutex poisoned; measurement disabled, CSV unavailable"
                    );
                }
                None
            }
        }
    }

    pub(super) fn could_own(&self, index: usize) -> bool {
        self.could_own_at(index, Instant::now())
    }

    pub(super) fn could_own_at(&self, index: usize, now: Instant) -> bool {
        let owner = self.owner_index.load(Ordering::Acquire);
        let elapsed = now.saturating_duration_since(self.epoch).as_millis() as u64;
        let expired = elapsed.saturating_sub(self.last_packet_millis.load(Ordering::Acquire))
            >= Self::LEASE_TIMEOUT.as_millis() as u64;
        !self.disabled.load(Ordering::Relaxed) && (owner == 0 || owner == index + 1 || expired)
    }

    pub(super) fn claim(&self, state: &mut ObserverState, key: OwnerKey, now: Instant) -> bool {
        if let Some(owner) = state.owner {
            if owner == key {
                self.touch(state, now);
                return true;
            }
            // Recheck under the guard: a packet may have renewed the lease after the fast check.
            if state
                .last_packet_at
                .is_some_and(|last| now.saturating_duration_since(last) < Self::LEASE_TIMEOUT)
            {
                return false;
            }
        }
        if state.ever_owned {
            state.withdraw_warmup_id();
            state.observer.mark_discontinuity(now);
            tracing::warn!(
                client = key.0,
                "avatar observer ownership changed; cadence discontinuity"
            );
        }
        state.ever_owned = true;
        state.owner = Some(key);
        self.touch(state, now);
        self.owner_index.store(key.0 + 1, Ordering::Release);
        self.owner_changed.notify_one();
        true
    }

    fn touch(&self, state: &mut ObserverState, now: Instant) {
        let now = state
            .last_packet_at
            .map(|last| last.max(now))
            .unwrap_or(now);
        state.last_packet_at = Some(now);
        self.last_packet_millis.store(
            now.saturating_duration_since(self.epoch).as_millis() as u64,
            Ordering::Release,
        );
    }

    pub(super) fn note_packet(&self, key: OwnerKey, now: Instant) {
        if self.owner_index.load(Ordering::Acquire) != key.0 + 1 {
            return;
        }
        if let Some(mut state) = self.lock() {
            if state.owner == Some(key) {
                self.touch(&mut state, now);
            }
        }
    }

    pub(super) fn release(&self, key: OwnerKey) {
        if !self.could_own(key.0) {
            return;
        }
        if let Some(mut state) = self.lock() {
            if state.owner == Some(key) {
                state.withdraw_warmup_id();
                state.owner = None;
                self.owner_index.store(0, Ordering::Release);
                self.owner_changed.notify_one();
            }
        }
    }
}

/// Clear a previous run before connecting any peers. The server can start
/// reading the file before the background publisher gets its first poll.
pub(super) fn reset_observer_id(path: &Path, config: &Path) -> Result<()> {
    if path.try_exists()? {
        ensure!(
            path.canonicalize()? != config.canonicalize()?,
            "observer ID output must be separate from the client config"
        );
    }
    remove_observer_id(path, None)
        .with_context(|| format!("clearing previous observer ID {}", path.display()))
}

fn remove_observer_id(path: &Path, expected: Option<u16>) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    // This is an operator-supplied path. Only remove regular files matching
    // the exact decimal format written below, never links or arbitrary input.
    ensure!(
        metadata.is_file() && (1..=5).contains(&metadata.len()),
        "expected a regular observer ID file"
    );
    let text = fs::read_to_string(path)?;
    let id = text.parse::<u16>().context("invalid observer ID file")?;
    ensure!(
        text == id.to_string() && expected.is_none_or(|old| old == id),
        "unexpected observer ID file"
    );
    fs::remove_file(path)?;
    Ok(())
}

fn write_observer_id(path: &Path, peer: u16) -> std::io::Result<()> {
    // Prepare the complete ID on the destination volume before publishing it.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    write!(temp, "{peer}")?;
    // Do not overwrite another file created after startup or a handover.
    temp.persist_noclobber(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn silent_owner_expires_but_control_packets_and_generations_are_checked() {
        let session =
            ObserverSession::new(AvatarObserver::new(40.0, 1, None, Duration::from_secs(60)));
        let start = session.epoch;
        assert!(session.claim(&mut session.lock().unwrap(), (0, 1), start));
        assert!(!session.could_own_at(1, start + Duration::from_secs(5)));
        // A stale generation must not renew the current owner's lease.
        session.note_packet((0, 2), start + Duration::from_secs(5));
        assert!(session.could_own_at(1, start + Duration::from_secs(6)));
        assert!(session.claim(
            &mut session.lock().unwrap(),
            (1, 3),
            start + Duration::from_secs(6)
        ));
        assert!(!session.claim(
            &mut session.lock().unwrap(),
            (0, 1),
            start + Duration::from_secs(7)
        ));
        session.release((0, 1));
        assert_eq!(session.lock().unwrap().owner, Some((1, 3)));
        session.note_packet((1, 3), start + Duration::from_secs(11));
        assert!(!session.could_own_at(0, start + Duration::from_secs(12)));
        assert!(session.could_own_at(0, start + Duration::from_secs(17)));
    }

    #[test]
    fn renewed_owner_rejects_takeover_after_a_stale_fast_check() {
        let session =
            ObserverSession::new(AvatarObserver::new(40.0, 1, None, Duration::from_secs(60)));
        let start = session.epoch;
        assert!(session.claim(&mut session.lock().unwrap(), (0, 1), start));
        let later = start + ObserverSession::LEASE_TIMEOUT;
        assert!(session.could_own_at(1, later));
        session.note_packet((0, 1), later);
        assert!(!session.claim(&mut session.lock().unwrap(), (1, 2), later));
    }

    #[tokio::test]
    async fn observer_elected_after_marker_is_published_during_capture() {
        check_observer_publication(false).await;
    }

    #[tokio::test]
    async fn warmup_observer_is_published_before_the_capture_marker() {
        check_observer_publication(true).await;
    }

    async fn check_observer_publication(warmup: bool) {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("start");
        let id = dir.path().join("nested/observer.id");
        let session = Arc::new(ObserverSession::new(AvatarObserver::new(
            40.0,
            1,
            Some(marker.clone()),
            Duration::from_secs(5),
        )));
        let client = crate::tests::test_client(0, "127.0.0.1:4296".parse().unwrap()).await;
        *client.transport.remote_peer_id.lock().await = Some(42);
        let key = (client.index, client.transport.connect_time);
        let clients = Arc::new(Mutex::new(vec![client]));
        let elect = || assert!(session.claim(&mut session.lock().unwrap(), key, Instant::now()));
        if warmup {
            elect();
        } else {
            std::fs::write(&marker, "").unwrap();
        }
        let shutdown = Shutdown::new();
        let task = tokio::spawn(session.clone().publish_id(clients, id.clone(), shutdown));
        time::timeout(Duration::from_secs(2), async {
            if !warmup {
                tokio::task::yield_now().await;
                assert!(!id.exists());
                elect();
            }
            while !id.exists() {
                time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(std::fs::read_to_string(&id).unwrap(), "42");
            if warmup {
                assert!(!marker.exists());
                session.release(key);
                while id.exists() {
                    time::sleep(Duration::from_millis(5)).await;
                }
                elect();
                while !id.exists() {
                    time::sleep(Duration::from_millis(5)).await;
                }
                // The first poll after the marker sees a disconnected owner.
                std::fs::write(&marker, "").unwrap();
                session.release(key);
            }
            task.await.unwrap().unwrap();
        })
        .await
        .unwrap();
        session.release(key);
        assert_eq!(std::fs::read_to_string(&id).unwrap(), "42");
    }

    #[tokio::test]
    async fn warmup_handover_before_the_next_poll_cannot_latch_the_old_id() {
        for expired in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join("start");
            let path = dir.path().join("observer.id");
            let session = Arc::new(ObserverSession::new(AvatarObserver::new(
                40.0,
                1,
                Some(marker.clone()),
                Duration::from_secs(5),
            )));
            let first = crate::tests::test_client(0, "127.0.0.1:4296".parse().unwrap()).await;
            let next = crate::tests::test_client(1, "127.0.0.1:4296".parse().unwrap()).await;
            *first.transport.remote_peer_id.lock().await = Some(7);
            *next.transport.remote_peer_id.lock().await = Some(11);
            let old_key = (first.index, first.transport.connect_time);
            let new_key = (next.index, next.transport.connect_time);
            let clients = Arc::new(Mutex::new(vec![first, next]));
            let now = Instant::now();
            assert!(session.claim(&mut session.lock().unwrap(), old_key, now));
            let task = tokio::spawn(session.clone().publish_id(
                clients,
                path.clone(),
                Shutdown::new(),
            ));
            time::timeout(Duration::from_secs(2), async {
                while !path.exists() {
                    tokio::task::yield_now().await;
                }
                assert_eq!(std::fs::read_to_string(&path).unwrap(), "7");
                // No yield between the handover and the server's first read.
                let handover = if expired {
                    now + ObserverSession::LEASE_TIMEOUT
                } else {
                    session.release(old_key);
                    now
                };
                assert!(session.claim(&mut session.lock().unwrap(), new_key, handover));
                std::fs::write(&marker, "").unwrap();
                assert!(!path.exists() || std::fs::read_to_string(&path).unwrap() == "11");
                task.await.unwrap().unwrap();
            })
            .await
            .unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "11");
        }
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_does_not_follow_or_remove_a_symlink_to_a_numeric_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("other");
        let config = dir.path().join("Config.xml");
        let id = dir.path().join("observer.id");
        fs::write(&target, "42").unwrap();
        fs::write(&config, "<Configuration/>").unwrap();
        std::os::unix::fs::symlink(&target, &id).unwrap();
        assert!(reset_observer_id(&id, &config).is_err());
        assert!(id.is_symlink());
        assert_eq!(fs::read_to_string(target).unwrap(), "42");
    }

    #[test]
    fn publication_preserves_unexpected_files_and_cleans_up_temporary_files() {
        let dir = tempfile::tempdir().unwrap();
        let id = dir.path().join("observer.id");
        write_observer_id(&id, 0).unwrap();
        assert_eq!(fs::read_to_string(&id).unwrap(), "0");
        assert!(remove_observer_id(&id, Some(42)).is_err());
        remove_observer_id(&id, Some(0)).unwrap();
        remove_observer_id(&id, None).unwrap();
        fs::write(&id, "another writer").unwrap();
        assert!(write_observer_id(&id, 42).is_err());
        assert_eq!(fs::read_to_string(&id).unwrap(), "another writer");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
