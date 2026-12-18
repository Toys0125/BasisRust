//! Opt-in transport packing for unreliable SCENE broadcasts. Messages are never coalesced.
use super::{ConnectedPeer, DeliveryMethod, PeerId, PeerSession, TransportHandle};
use crate::benchmark_validation::Counter;
use anyhow::{Context, Result};
use basis_protocol::channels;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc as sync_mpsc, Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

const INBOX_CAPACITY: usize = 1024;
const FANOUT_LANES: usize = 8;
const LANE_CAPACITY: usize = 2;
const MAX_BATCH_MESSAGES: usize = 128;
const MAX_BATCH_BYTES: usize = 64 * 1024;

#[cfg(any(feature = "benchmark-validation", test))]
#[derive(Debug, Clone, Copy, Default)]
pub struct SceneRelaySnapshot {
    pub peer_queue_limit: u64,
    /// Reserved recipient work, including work subsequently discarded on errors or staleness.
    pub admitted_recipient_messages: u64,
    /// Recipient messages explicitly refused by the pending-work quota.
    pub rejected_recipient_messages: u64,
    pub pending_recipient_messages: u64,
    pub peak_peer_pending_messages: u64,
    pub enqueued_messages: u64,
    pub dequeued_messages: u64,
    /// Logical recipient attempts, not delivered messages.
    pub attempted_recipient_messages: u64,
    /// Successfully submitted UDP datagrams, not logical-message receipts.
    pub sent_datagrams: u64,
    pub stale_recipient_messages: u64,
    pub queue_backpressure: u64,
    pub fanout_backpressure: u64,
    pub enqueue_errors: u64,
    pub send_errors: u64,
}

#[derive(Default)]
#[cfg_attr(not(any(feature = "benchmark-validation", test)), derive(Clone))]
struct Counters {
    admitted: Counter,
    rejected: Counter,
    pending: Counter,
    peak_peer_pending: Counter,
    enqueued: Counter,
    dequeued: Counter,
    attempted: Counter,
    datagrams: Counter,
    stale: Counter,
    inbox_waits: Counter,
    lane_waits: Counter,
    enqueue_errors: Counter,
    send_errors: Counter,
}

#[cfg(any(feature = "benchmark-validation", test))]
type SharedCounters = Arc<Counters>;
#[cfg(not(any(feature = "benchmark-validation", test)))]
type SharedCounters = Counters;

fn new_counters() -> SharedCounters {
    #[cfg(any(feature = "benchmark-validation", test))]
    {
        Arc::new(Counters::default())
    }
    #[cfg(not(any(feature = "benchmark-validation", test)))]
    {
        Counters::default()
    }
}

// No diagnostic storage or reference-counted telemetry handles in normal builds.
#[cfg(not(any(feature = "benchmark-validation", test)))]
const _: () = assert!(std::mem::size_of::<SharedCounters>() == 0);

pub(super) struct SceneRecipient {
    session: PeerSession,
    pending: Arc<AtomicU64>,
}

struct PendingPermit {
    pending: Arc<AtomicU64>,
    count: u64,
}

impl PendingPermit {
    fn reserve_count(pending: &Arc<AtomicU64>, limit: u64) -> Option<u64> {
        let previous = pending
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                if limit != 0 && count >= limit {
                    None
                } else {
                    count.checked_add(1)
                }
            })
            .ok()?;
        Some(previous + 1)
    }

    #[cfg(test)]
    fn reserve(pending: &Arc<AtomicU64>, limit: u64) -> Option<(Self, u64)> {
        let depth = Self::reserve_count(pending, limit)?;
        Some((
            Self {
                pending: pending.clone(),
                count: 1,
            },
            depth,
        ))
    }

    fn grouped(pending: Arc<AtomicU64>, count: u64) -> Self {
        Self { pending, count }
    }
}

impl Drop for PendingPermit {
    fn drop(&mut self) {
        if self.count != 0 {
            self.pending.fetch_sub(self.count, Ordering::Relaxed);
        }
    }
}

struct Input {
    payload: Bytes,
    roster: Arc<Vec<SceneRecipient>>,
    admitted: Vec<u64>,
    admitted_count: u64,
    counters: SharedCounters,
}

impl Input {
    fn admitted_at(&self, recipient: usize) -> bool {
        self.admitted
            .get(recipient / 64)
            .is_some_and(|word| word & (1u64 << (recipient % 64)) != 0)
    }

    fn transfer_recipient(&mut self, recipient: usize) {
        let bit = 1u64 << (recipient % 64);
        let word = &mut self.admitted[recipient / 64];
        debug_assert_ne!(*word & bit, 0);
        *word &= !bit;
        self.admitted_count -= 1;
    }
}

impl Drop for Input {
    fn drop(&mut self) {
        let mut released = 0u64;
        for (word_index, word) in self.admitted.iter_mut().enumerate() {
            let mut bits = *word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                if let Some(recipient) = self.roster.get(word_index * 64 + bit) {
                    recipient.pending.fetch_sub(1, Ordering::Relaxed);
                    released += 1;
                }
            }
            *word = 0;
        }
        debug_assert_eq!(released, self.admitted_count);
        if released != 0 {
            self.counters.pending.fetch_sub(released, Ordering::Relaxed);
        }
        self.admitted_count = 0;
    }
}

struct TargetBatch {
    session: PeerSession,
    payloads: Arc<Vec<(u8, Bytes)>>,
    message_mask: u128,
    permit: PendingPermit,
    counters: SharedCounters,
}

impl Drop for TargetBatch {
    fn drop(&mut self) {
        self.counters
            .pending
            .fetch_sub(self.permit.count, Ordering::Relaxed);
    }
}

type LaneBatch = Vec<TargetBatch>;

pub(super) struct SceneRelay {
    peer_queue_limit: u64,
    roster: Mutex<Arc<Vec<SceneRecipient>>>,
    sender: Mutex<Option<mpsc::Sender<Input>>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    counters: SharedCounters,
}

pub(super) fn batch_interval(value: Option<&str>) -> Result<Option<Duration>> {
    let millis = value
        .unwrap_or("0")
        .parse::<u64>()
        .context("BASIS_SCENE_BATCH_MS must be 0 (disabled), 1, 2, or 3")?;
    anyhow::ensure!(
        millis <= 3,
        "BASIS_SCENE_BATCH_MS must be 0 (disabled), 1, 2, or 3"
    );
    Ok((millis > 0).then_some(Duration::from_millis(millis)))
}

pub(super) fn peer_queue_limit(value: Option<&str>) -> Result<u64> {
    value.unwrap_or("0").parse::<u64>().context(
        "BASIS_SCENE_PEER_QUEUE_LIMIT must be a nonnegative integer (0 disables the quota)",
    )
}

pub(super) fn eligible(channel: u8, delivery: DeliveryMethod, recipients: &[PeerId]) -> bool {
    channel == channels::SCENE && delivery == DeliveryMethod::Unreliable && recipients.is_empty()
}

#[cfg(test)]
pub(super) fn snapshot_recipients(
    peers: &DashMap<PeerId, ConnectedPeer>,
    source: PeerId,
) -> Vec<SceneRecipient> {
    roster_recipients(peers)
        .into_iter()
        .filter(|recipient| recipient.session.peer_id() != source)
        .collect()
}

fn roster_recipients(peers: &DashMap<PeerId, ConnectedPeer>) -> Vec<SceneRecipient> {
    let mut recipients = Vec::with_capacity(peers.len());
    recipients.extend(peers.iter().filter_map(|peer| {
        peer.session.clone().map(|session| SceneRecipient {
            session,
            pending: peer.scene_pending.clone(),
        })
    }));
    recipients
}

impl SceneRelay {
    pub(super) fn from_env(
        transport: &TransportHandle,
        peers: Arc<DashMap<PeerId, ConnectedPeer>>,
    ) -> Result<Option<Self>> {
        let value = std::env::var("BASIS_SCENE_BATCH_MS").ok();
        let limit = peer_queue_limit(
            std::env::var("BASIS_SCENE_PEER_QUEUE_LIMIT")
                .ok()
                .as_deref(),
        )?;
        batch_interval(value.as_deref())?
            .map(|interval| Self::start(transport, peers, interval, limit))
            .transpose()
    }

    fn start(
        transport: &TransportHandle,
        peers: Arc<DashMap<PeerId, ConnectedPeer>>,
        interval: Duration,
        peer_queue_limit: u64,
    ) -> Result<Self> {
        let counters = new_counters();
        let mut threads = Vec::new();
        let mut lanes = Vec::new();
        for index in 0..FANOUT_LANES {
            let sender = match transport.dedicated_unreliable_sender() {
                Ok(sender) => sender,
                Err(error) => {
                    drop(lanes);
                    join_threads(threads)?;
                    return Err(error.into());
                }
            };
            let (tx, rx) = sync_mpsc::sync_channel::<LaneBatch>(LANE_CAPACITY);
            let stats = counters.clone();
            let authenticated = peers.clone();
            match thread::Builder::new()
                .name(format!("scene-fanout-{index}"))
                .spawn(move || {
                    while let Ok(batch) = rx.recv() {
                        for target in batch {
                            send_target(&sender, &authenticated, &stats, target);
                        }
                    }
                }) {
                Ok(handle) => {
                    threads.push(handle);
                    lanes.push(tx);
                }
                Err(error) => {
                    drop(lanes);
                    join_threads(threads)?;
                    return Err(error.into());
                }
            }
        }
        let (sender, receiver) = mpsc::channel(INBOX_CAPACITY);
        let stats = counters.clone();
        match thread::Builder::new()
            .name("scene-collector".into())
            .spawn(move || {
                collect(receiver, lanes, stats, interval);
            }) {
            Ok(handle) => threads.insert(0, handle),
            Err(error) => {
                // The failed spawn drops its closure and lane senders, closing receivers.
                join_threads(threads)?;
                return Err(error.into());
            }
        }
        tracing::info!(
            batch_ms = interval.as_millis(),
            lanes = FANOUT_LANES,
            inbox_capacity = INBOX_CAPACITY,
            peer_queue_limit,
            "scene batching enabled"
        );
        Ok(Self {
            peer_queue_limit,
            roster: Mutex::new(Arc::new(roster_recipients(&peers))),
            sender: Mutex::new(Some(sender)),
            threads: Mutex::new(threads),
            counters,
        })
    }

    #[cfg(test)]
    pub(super) async fn enqueue(
        &self,
        payload: Bytes,
        recipients: Vec<SceneRecipient>,
    ) -> Result<()> {
        self.enqueue_roster(payload, Arc::new(recipients), None)
            .await
    }

    pub(super) async fn enqueue_broadcast(&self, payload: Bytes, source: PeerId) -> Result<()> {
        let roster = self.roster.lock().clone();
        self.enqueue_roster(payload, roster, Some(source)).await
    }

    pub(super) fn refresh_roster(&self, peers: &DashMap<PeerId, ConnectedPeer>) {
        let mut roster = self.roster.lock();
        *roster = Arc::new(roster_recipients(peers));
    }

    async fn enqueue_roster(
        &self,
        payload: Bytes,
        roster: Arc<Vec<SceneRecipient>>,
        excluded_peer: Option<PeerId>,
    ) -> Result<()> {
        let sender = self.sender.lock().clone();
        let Some(sender) = sender else {
            self.counters.enqueue_errors.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("scene relay admission closed");
        };
        let mut considered = 0u64;
        let mut rejected = 0u64;
        let mut admitted_count = 0u64;
        let mut peak = 0;
        let mut admitted = vec![0u64; roster.len().div_ceil(64)];
        for (index, recipient) in roster.iter().enumerate() {
            if excluded_peer == Some(recipient.session.peer_id()) {
                continue;
            }
            considered += 1;
            if let Some(depth) =
                PendingPermit::reserve_count(&recipient.pending, self.peer_queue_limit)
            {
                admitted[index / 64] |= 1u64 << (index % 64);
                admitted_count += 1;
                peak = peak.max(depth);
            } else {
                rejected += 1;
            }
        }
        self.counters
            .rejected
            .fetch_add(rejected, Ordering::Relaxed);
        if considered != 0 && admitted_count == 0 {
            return Ok(());
        }
        self.counters
            .admitted
            .fetch_add(admitted_count, Ordering::Relaxed);
        self.counters
            .pending
            .fetch_add(admitted_count, Ordering::Relaxed);
        self.counters
            .peak_peer_pending
            .fetch_max(peak, Ordering::Relaxed);
        let input = Input {
            payload,
            roster,
            admitted,
            admitted_count,
            counters: self.counters.clone(),
        };
        let result = match sender.try_send(input) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(input)) => {
                self.counters.inbox_waits.fetch_add(1, Ordering::Relaxed);
                sender
                    .send(input)
                    .await
                    .map_err(|_| anyhow::anyhow!("scene relay inbox closed"))
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(anyhow::anyhow!("scene relay inbox closed"))
            }
        };
        if result.is_ok() {
            self.counters.enqueued.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.enqueue_errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    #[cfg(any(feature = "benchmark-validation", test))]
    pub(super) fn snapshot(&self) -> SceneRelaySnapshot {
        let stats = &self.counters;
        SceneRelaySnapshot {
            peer_queue_limit: self.peer_queue_limit,
            admitted_recipient_messages: stats.admitted.load(Ordering::Relaxed),
            rejected_recipient_messages: stats.rejected.load(Ordering::Relaxed),
            pending_recipient_messages: stats.pending.load(Ordering::Relaxed),
            peak_peer_pending_messages: stats.peak_peer_pending.load(Ordering::Relaxed),
            enqueued_messages: stats.enqueued.load(Ordering::Relaxed),
            dequeued_messages: stats.dequeued.load(Ordering::Relaxed),
            attempted_recipient_messages: stats.attempted.load(Ordering::Relaxed),
            sent_datagrams: stats.datagrams.load(Ordering::Relaxed),
            stale_recipient_messages: stats.stale.load(Ordering::Relaxed),
            queue_backpressure: stats.inbox_waits.load(Ordering::Relaxed),
            fanout_backpressure: stats.lane_waits.load(Ordering::Relaxed),
            enqueue_errors: stats.enqueue_errors.load(Ordering::Relaxed),
            send_errors: stats.send_errors.load(Ordering::Relaxed),
        }
    }

    /// Call after ingress handlers finish; closing the last sender drains accepted input.
    pub(super) async fn drain(&self) -> Result<()> {
        self.sender.lock().take();
        let threads = std::mem::take(&mut *self.threads.lock());
        tokio::task::spawn_blocking(move || join_threads(threads))
            .await
            .context("joining scene relay threads")??;
        #[cfg(any(feature = "benchmark-validation", test))]
        tracing::info!(snapshot = ?self.snapshot(), "scene relay drained");
        Ok(())
    }
}

impl Drop for SceneRelay {
    fn drop(&mut self) {
        self.sender.get_mut().take();
        let threads = std::mem::take(self.threads.get_mut());
        if let Err(error) = join_threads(threads) {
            tracing::error!(%error, "scene relay cleanup failed");
        }
    }
}

fn join_threads(threads: Vec<JoinHandle<()>>) -> Result<()> {
    let mut failed = false;
    for thread in threads {
        failed |= thread.join().is_err();
    }
    anyhow::ensure!(!failed, "scene relay thread panicked");
    Ok(())
}

fn collect(
    mut receiver: mpsc::Receiver<Input>,
    lanes: Vec<sync_mpsc::SyncSender<LaneBatch>>,
    counters: SharedCounters,
    interval: Duration,
) {
    let mut pending = None;
    loop {
        let Some(first) = pending.take().or_else(|| receiver.blocking_recv()) else {
            break;
        };
        let deadline = Instant::now() + interval;
        let mut bytes = first.payload.len();
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH_MESSAGES
            && bytes < MAX_BATCH_BYTES
            && Instant::now() < deadline
        {
            match receiver.try_recv() {
                Ok(input) => {
                    if bytes.saturating_add(input.payload.len()) > MAX_BATCH_BYTES {
                        pending = Some(input);
                        break;
                    }
                    bytes += input.payload.len();
                    batch.push(input);
                }
                Err(mpsc::error::TryRecvError::Disconnected) => break,
                Err(mpsc::error::TryRecvError::Empty) => {
                    thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_micros(100)),
                    );
                }
            }
        }
        counters
            .dequeued
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        let grouped = group_recipients(batch);
        for (lane, batch) in lanes.iter().zip(grouped) {
            if batch.is_empty() {
                continue;
            }
            let result = match lane.try_send(batch) {
                Ok(()) => continue,
                Err(sync_mpsc::TrySendError::Full(batch)) => {
                    counters.lane_waits.fetch_add(1, Ordering::Relaxed);
                    lane.send(batch).map_err(|error| error.0)
                }
                Err(sync_mpsc::TrySendError::Disconnected(batch)) => Err(batch),
            };
            if let Err(batch) = result {
                counters.send_errors.fetch_add(
                    batch
                        .iter()
                        .map(|target| target.message_mask.count_ones() as u64)
                        .sum::<u64>(),
                    Ordering::Relaxed,
                );
                tracing::error!("scene fanout lane closed before draining accepted input");
            }
        }
    }
    // Dropping senders closes each lane after its queued batches; owners join every lane.
}

fn group_recipients(mut batch: Vec<Input>) -> Vec<LaneBatch> {
    debug_assert!(batch.len() <= MAX_BATCH_MESSAGES);
    let payloads = Arc::new(
        batch
            .iter()
            .map(|input| (channels::SCENE, input.payload.clone()))
            .collect::<Vec<_>>(),
    );
    let mut targets: HashMap<PeerId, Vec<TargetBatch>> = HashMap::new();
    let mut start = 0usize;
    while start < batch.len() {
        let roster = Arc::clone(&batch[start].roster);
        let mut end = start + 1;
        while end < batch.len() && Arc::ptr_eq(&roster, &batch[end].roster) {
            end += 1;
        }

        // Recipient-major traversal clones a session and pending Arc once per recipient per
        // exact roster run, while its mask identifies this recipient's admitted messages.
        for (recipient_index, recipient) in roster.iter().enumerate() {
            let mut message_mask = 0u128;
            let mut permit_count = 0u64;
            for (offset, input) in batch[start..end].iter_mut().enumerate() {
                if input.admitted_at(recipient_index) {
                    message_mask |= 1u128 << (start + offset);
                    permit_count += 1;
                    input.transfer_recipient(recipient_index);
                }
            }
            if permit_count == 0 {
                continue;
            }
            let groups = targets.entry(recipient.session.peer_id()).or_default();
            if let Some(target) = groups.last_mut().filter(|target| {
                target.session.same_connection(&recipient.session)
                    && Arc::ptr_eq(&target.permit.pending, &recipient.pending)
            }) {
                target.message_mask |= message_mask;
                target.permit.count += permit_count;
            } else {
                groups.push(TargetBatch {
                    session: recipient.session.clone(),
                    payloads: payloads.clone(),
                    message_mask,
                    permit: PendingPermit::grouped(recipient.pending.clone(), permit_count),
                    counters: batch[start].counters.clone(),
                });
            }
        }
        start = end;
    }
    let mut lanes: Vec<LaneBatch> = (0..FANOUT_LANES).map(|_| Vec::new()).collect();
    for (peer, targets) in targets {
        lanes[peer as usize % FANOUT_LANES].extend(targets);
    }
    lanes
}

fn send_target(
    transport: &TransportHandle,
    peers: &DashMap<PeerId, ConnectedPeer>,
    counters: &Counters,
    target: TargetBatch,
) {
    let count = target.message_mask.count_ones() as u64;
    let authenticated = peers.get(&target.session.peer_id()).is_some_and(|peer| {
        peer.session
            .as_ref()
            .is_some_and(|session| session.same_connection(&target.session))
    });
    let lease = target.session.try_read_lease();
    if !authenticated || lease.is_none() || !transport.is_current_session(&target.session) {
        counters.stale.fetch_add(count, Ordering::Relaxed);
        return;
    }
    // The read lease survives every direct send. The transport also validates the
    // incarnation; snapshots never turn into a fresh numeric-peer lookup.
    let _lease = lease;
    counters.attempted.fetch_add(count, Ordering::Relaxed);
    let result = if target.message_mask == full_message_mask(target.payloads.len()) {
        transport.try_send_session_many_unreliable_packets(&target.session, &target.payloads)
    } else {
        let mut packets = [(0u8, &[][..], None); MAX_BATCH_MESSAGES];
        let mut len = 0usize;
        let mut mask = target.message_mask;
        while mask != 0 {
            let index = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let (channel, payload) = &target.payloads[index];
            packets[len] = (*channel, payload.as_ref(), None);
            len += 1;
        }
        transport.try_send_session_many_unreliable_packets(&target.session, &packets[..len])
    };
    match result {
        Ok(datagrams) => {
            counters
                .datagrams
                .fetch_add(datagrams as u64, Ordering::Relaxed);
        }
        Err(error) => {
            counters.send_errors.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(peer = target.session.peer_id(), %error, "scene batch send failed");
        }
    }
    // A partial result is a datagram count only. Socket refusals are recorded by
    // the existing transport wouldBlock/nonReliableDroppedDatagrams counters.
}

fn full_message_mask(count: usize) -> u128 {
    debug_assert!(count <= MAX_BATCH_MESSAGES);
    match count {
        0 => 0,
        128 => u128::MAX,
        count => (1u128 << count) - 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use basis_protocol::{
        io::NetWriter,
        messages::{BasisSerialize, RemoteSceneDataMessage, ServerSceneDataMessage},
        version::LITENETLIB_PROTOCOL_ID,
    };
    use basis_transport::{PacketProperty, ServerEvent};
    use tokio::{net::UdpSocket, time::timeout};

    async fn connect(
        transport: &TransportHandle,
        events: &mut mpsc::Receiver<ServerEvent>,
        stamp: i64,
    ) -> (PeerSession, UdpSocket) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket
            .connect(transport.local_addr().unwrap())
            .await
            .unwrap();
        let mut writer = NetWriter::new();
        writer.put_u8(PacketProperty::ConnectRequest as u8);
        writer.put_i32(LITENETLIB_PROTOCOL_ID);
        writer.put_i64(stamp);
        writer.put_i32(0);
        writer.put_u8(16);
        writer.put_bytes(&[0; 16]);
        socket.send(writer.as_slice()).await.unwrap();
        let request = loop {
            if let ServerEvent::ConnectionRequest(request) =
                timeout(Duration::from_secs(2), events.recv())
                    .await
                    .unwrap()
                    .unwrap()
            {
                break request;
            }
        };
        let session = transport.accept_session(&request).await.unwrap();
        let mut accept = [0; 64];
        socket.recv(&mut accept).await.unwrap();
        (session, socket)
    }

    fn admit(peers: &DashMap<PeerId, ConnectedPeer>, session: &PeerSession) {
        let mut peer = crate::tests::test_connected_peer(session.peer_id());
        peer.session = Some(session.clone());
        peers.insert(session.peer_id(), peer);
    }

    // Independent readers pin both transport formats rather than treating a
    // successful API return as proof of payload conservation.
    fn scene_payloads(packet: &[u8]) -> Vec<Vec<u8>> {
        match PacketProperty::from_byte(packet[0]) {
            Some(PacketProperty::Merged) => {
                let mut bytes = &packet[1..];
                let mut messages = Vec::new();
                while !bytes.is_empty() {
                    let len = u16::from_le_bytes(bytes[..2].try_into().unwrap()) as usize;
                    messages.extend(scene_payloads(&bytes[2..2 + len]));
                    bytes = &bytes[2 + len..];
                }
                messages
            }
            Some(PacketProperty::CompactMerged) => {
                let mut bytes = &packet[1..];
                let mut messages = Vec::new();
                while !bytes.is_empty() {
                    let tag = bytes[0];
                    bytes = &bytes[1..];
                    let len = if tag & 0x80 != 0 {
                        let len = u16::from_le_bytes(bytes[..2].try_into().unwrap()) as usize;
                        bytes = &bytes[2..];
                        len
                    } else {
                        let len = bytes[0] as usize;
                        bytes = &bytes[1..];
                        len
                    };
                    assert_eq!(tag & 0x40, 0);
                    assert_eq!(tag & 0x3f, channels::SCENE);
                    messages.push(bytes[..len].to_vec());
                    bytes = &bytes[len..];
                }
                messages
            }
            Some(PacketProperty::Unreliable) if packet[1] == channels::SCENE => {
                vec![packet[2..].to_vec()]
            }
            _ => Vec::new(),
        }
    }

    async fn receive(socket: &UdpSocket, count: usize) -> (Vec<Vec<u8>>, bool) {
        let mut output = Vec::new();
        let mut merged = false;
        let mut bytes = [0; 65535];
        while output.len() < count {
            let len = timeout(Duration::from_secs(2), socket.recv(&mut bytes))
                .await
                .unwrap()
                .unwrap();
            merged |= matches!(
                PacketProperty::from_byte(bytes[0]),
                Some(PacketProperty::Merged | PacketProperty::CompactMerged)
            );
            output.extend(scene_payloads(&bytes[..len]));
        }
        output.sort();
        (output, merged)
    }

    fn reserved_mask_input(
        payload: &'static [u8],
        roster: Arc<Vec<SceneRecipient>>,
        admitted_indices: &[usize],
        counters: SharedCounters,
    ) -> Input {
        let mut admitted = vec![0u64; roster.len().div_ceil(64)];
        for &index in admitted_indices {
            assert!(PendingPermit::reserve_count(&roster[index].pending, 70).is_some());
            admitted[index / 64] |= 1u64 << (index % 64);
        }
        let admitted_count = admitted_indices.len() as u64;
        counters
            .admitted
            .fetch_add(admitted_count, Ordering::Relaxed);
        counters
            .pending
            .fetch_add(admitted_count, Ordering::Relaxed);
        Input {
            payload: Bytes::from_static(payload),
            roster,
            admitted,
            admitted_count,
            counters,
        }
    }

    fn reserved_input(
        payload: &'static [u8],
        session: PeerSession,
        pending: Arc<AtomicU64>,
        counters: SharedCounters,
    ) -> Input {
        let roster = Arc::new(vec![SceneRecipient { session, pending }]);
        reserved_mask_input(payload, roster, &[0], counters)
    }

    fn admitted_sessions(input: &Input) -> Vec<PeerSession> {
        input
            .roster
            .iter()
            .enumerate()
            .filter(|(index, _)| input.admitted_at(*index))
            .map(|(_, recipient)| recipient.session.clone())
            .collect()
    }

    #[test]
    fn quota_is_hard_bounded_under_concurrent_reservation() {
        let pending = Arc::new(AtomicU64::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(17));
        let mut threads = Vec::new();
        for _ in 0..16 {
            let pending = pending.clone();
            let barrier = barrier.clone();
            threads.push(thread::spawn(move || {
                let permits: Vec<_> = (0..10)
                    .filter_map(|_| PendingPermit::reserve(&pending, 70))
                    .collect();
                assert!(pending.load(Ordering::Relaxed) <= 70);
                barrier.wait();
                barrier.wait();
                permits.len()
            }));
        }
        barrier.wait();
        assert_eq!(pending.load(Ordering::Relaxed), 70);
        assert!(PendingPermit::reserve(&pending, 70).is_none());
        barrier.wait();
        assert_eq!(
            threads
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .sum::<usize>(),
            70
        );
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        let unlimited: Vec<_> = (0..71)
            .map(|_| PendingPermit::reserve(&pending, 0).unwrap())
            .collect();
        assert_eq!(pending.load(Ordering::Relaxed), 71);
        drop(unlimited);
        assert_eq!(pending.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn collector_shares_batch_payloads_and_preserves_recipient_sequences() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (first, _) = connect(&transport, &mut events, 1).await;
        let (second, _) = connect(&transport, &mut events, 2).await;
        let counters = new_counters();
        let first_pending = Arc::new(AtomicU64::new(0));
        let second_pending = Arc::new(AtomicU64::new(0));
        let roster = Arc::new(vec![
            SceneRecipient {
                session: first.clone(),
                pending: first_pending.clone(),
            },
            SceneRecipient {
                session: second.clone(),
                pending: second_pending.clone(),
            },
        ]);
        let grouped = group_recipients(vec![
            reserved_mask_input(b"one", roster.clone(), &[0], counters.clone()),
            reserved_mask_input(b"two", roster.clone(), &[0], counters.clone()),
            reserved_mask_input(b"two", roster.clone(), &[1], counters.clone()),
            reserved_mask_input(b"three", roster, &[0], counters.clone()),
        ]);
        let targets: Vec<_> = grouped.into_iter().flatten().collect();
        let first_target = targets
            .iter()
            .find(|target| target.session.same_connection(&first))
            .unwrap();
        let second_target = targets
            .iter()
            .find(|target| target.session.same_connection(&second))
            .unwrap();

        assert_eq!(first_target.message_mask, 0b1011);
        assert_eq!(second_target.message_mask, 0b0100);
        assert!(Arc::ptr_eq(&first_target.payloads, &second_target.payloads));
        assert_eq!(
            first_target
                .payloads
                .iter()
                .map(|(_, payload)| payload.as_ref())
                .collect::<Vec<_>>(),
            [b"one".as_slice(), b"two", b"two", b"three"]
        );
        assert_eq!(full_message_mask(128), u128::MAX);
        drop(targets);
        assert_eq!(first_pending.load(Ordering::Relaxed), 0);
        assert_eq!(second_pending.load(Ordering::Relaxed), 0);
        transport.shutdown();
    }

    #[tokio::test]
    async fn grouping_preserves_consecutive_roster_runs_and_replacement_order() {
        let (old_transport, mut old_events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (old, _) = connect(&old_transport, &mut old_events, 31).await;
        let (new_transport, mut new_events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (replacement, _) = connect(&new_transport, &mut new_events, 32).await;
        assert_eq!(old.peer_id(), replacement.peer_id());
        let old_pending = Arc::new(AtomicU64::new(0));
        let new_pending = Arc::new(AtomicU64::new(0));
        let old_roster = Arc::new(vec![SceneRecipient {
            session: old.clone(),
            pending: old_pending.clone(),
        }]);
        let new_roster = Arc::new(vec![SceneRecipient {
            session: replacement.clone(),
            pending: new_pending.clone(),
        }]);
        let counters = new_counters();
        let targets: Vec<_> = group_recipients(vec![
            reserved_mask_input(b"old-a", old_roster.clone(), &[0], counters.clone()),
            reserved_mask_input(b"old-b", old_roster.clone(), &[0], counters.clone()),
            reserved_mask_input(b"new-c", new_roster, &[0], counters.clone()),
            reserved_mask_input(b"old-d", old_roster, &[0], counters.clone()),
        ])
        .into_iter()
        .flatten()
        .collect();
        assert_eq!(targets.len(), 3);
        assert!(targets[0].session.same_connection(&old));
        assert_eq!(targets[0].message_mask, 0b0011);
        assert!(targets[1].session.same_connection(&replacement));
        assert_eq!(targets[1].message_mask, 0b0100);
        assert!(targets[2].session.same_connection(&old));
        assert_eq!(targets[2].message_mask, 0b1000);
        drop(targets);
        assert_eq!(old_pending.load(Ordering::Relaxed), 0);
        assert_eq!(new_pending.load(Ordering::Relaxed), 0);
        assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
        old_transport.shutdown();
        new_transport.shutdown();
    }

    #[tokio::test]
    async fn cached_roster_tracks_membership_and_excludes_broadcast_source() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (source, _) = connect(&transport, &mut events, 11).await;
        let (other, _) = connect(&transport, &mut events, 12).await;
        let (sender, mut receiver) = mpsc::channel(8);
        let peers = DashMap::new();
        admit(&peers, &source);
        admit(&peers, &other);
        let relay = SceneRelay {
            peer_queue_limit: 0,
            roster: Mutex::new(Arc::new(Vec::new())),
            sender: Mutex::new(Some(sender)),
            threads: Mutex::new(Vec::new()),
            counters: Arc::new(Counters::default()),
        };

        relay.refresh_roster(&peers);
        relay
            .enqueue_broadcast(Bytes::from_static(b"initial"), source.peer_id())
            .await
            .unwrap();
        let initial = receiver.recv().await.unwrap();
        let initial_recipients = admitted_sessions(&initial);
        assert_eq!(initial_recipients.len(), 1);
        assert!(initial_recipients[0].same_connection(&other));
        drop(initial);

        let (newcomer, _) = connect(&transport, &mut events, 13).await;
        admit(&peers, &newcomer);
        relay.refresh_roster(&peers);
        relay
            .enqueue_broadcast(Bytes::from_static(b"joined"), source.peer_id())
            .await
            .unwrap();
        let joined = receiver.recv().await.unwrap();
        let joined_recipients = admitted_sessions(&joined);
        assert_eq!(joined_recipients.len(), 2);
        assert!(joined_recipients
            .iter()
            .any(|session| session.same_connection(&other)));
        assert!(joined_recipients
            .iter()
            .any(|session| session.same_connection(&newcomer)));
        drop(joined);

        peers.remove(&other.peer_id());
        relay.refresh_roster(&peers);
        relay
            .enqueue_broadcast(Bytes::from_static(b"left"), source.peer_id())
            .await
            .unwrap();
        let left = receiver.recv().await.unwrap();
        let left_recipients = admitted_sessions(&left);
        assert_eq!(left_recipients.len(), 1);
        assert!(left_recipients[0].same_connection(&newcomer));
        drop(left);
        transport.shutdown();
    }

    #[tokio::test]
    async fn quota_rejects_only_saturated_recipient_and_restores_capacity_on_discard() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (full, _) = connect(&transport, &mut events, 1).await;
        let (healthy, _) = connect(&transport, &mut events, 2).await;
        let peers = DashMap::new();
        admit(&peers, &full);
        admit(&peers, &healthy);
        let (sender, mut receiver) = mpsc::channel(8);
        let relay = SceneRelay {
            peer_queue_limit: 2,
            roster: Mutex::new(Arc::new(Vec::new())),
            sender: Mutex::new(Some(sender)),
            threads: Mutex::new(Vec::new()),
            counters: Arc::new(Counters::default()),
        };
        let full_pending = peers.get(&full.peer_id()).unwrap().scene_pending.clone();
        for _ in 0..2 {
            relay
                .enqueue(
                    Bytes::from_static(b"full"),
                    snapshot_recipients(&peers, healthy.peer_id()),
                )
                .await
                .unwrap();
        }
        // Rejecting every target must return promptly without queueing another input.
        relay
            .enqueue(
                Bytes::from_static(b"rejected"),
                snapshot_recipients(&peers, healthy.peer_id()),
            )
            .await
            .unwrap();
        relay
            .enqueue(
                Bytes::from_static(b"mixed"),
                snapshot_recipients(&peers, u16::MAX),
            )
            .await
            .unwrap();
        let first = receiver.recv().await.unwrap();
        let second = receiver.recv().await.unwrap();
        let mixed = receiver.recv().await.unwrap();
        let mixed_recipients = admitted_sessions(&mixed);
        assert_eq!(mixed_recipients.len(), 1);
        assert!(mixed_recipients[0].same_connection(&healthy));
        assert!(receiver.try_recv().is_err());
        assert_eq!(relay.snapshot().rejected_recipient_messages, 2);
        assert_eq!(relay.snapshot().admitted_recipient_messages, 3);
        assert_eq!(relay.snapshot().pending_recipient_messages, 3);
        assert_eq!(relay.snapshot().peak_peer_pending_messages, 2);
        drop((first, second, mixed));
        assert_eq!(relay.snapshot().pending_recipient_messages, 0);
        assert_eq!(full_pending.load(Ordering::Relaxed), 0);
        relay
            .enqueue(
                Bytes::from_static(b"restored"),
                snapshot_recipients(&peers, healthy.peer_id()),
            )
            .await
            .unwrap();
        drop(receiver.recv().await.unwrap());
        drop(receiver);
        assert!(relay
            .enqueue(
                Bytes::from_static(b"closed"),
                snapshot_recipients(&peers, healthy.peer_id())
            )
            .await
            .is_err());
        assert_eq!(relay.snapshot().pending_recipient_messages, 0);
        assert_eq!(full_pending.load(Ordering::Relaxed), 0);
        transport.shutdown();
    }

    #[tokio::test]
    async fn lane_failure_and_udp_send_error_release_pending_work() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (session, _) = connect(&transport, &mut events, 1).await;
        let peers = DashMap::new();
        admit(&peers, &session);
        let pending = peers.get(&session.peer_id()).unwrap().scene_pending.clone();
        let counters = new_counters();
        let (sender, receiver) = mpsc::channel(1);
        sender
            .send(reserved_input(
                b"closed-lane",
                session.clone(),
                pending.clone(),
                counters.clone(),
            ))
            .await
            .unwrap();
        drop(sender);
        let lanes = (0..FANOUT_LANES)
            .map(|_| {
                let (sender, receiver) = sync_mpsc::sync_channel::<LaneBatch>(1);
                drop(receiver);
                sender
            })
            .collect();
        let stats = counters.clone();
        tokio::task::spawn_blocking(move || {
            collect(receiver, lanes, stats, Duration::from_millis(1))
        })
        .await
        .unwrap();
        assert_eq!(counters.send_errors.load(Ordering::Relaxed), 1);
        assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        // A datagram larger than the UDP payload maximum makes the native send fail.
        let mut input = reserved_input(b"oversized", session, pending.clone(), counters.clone());
        input.payload = Bytes::from(vec![0; 70_000]);
        let grouped = group_recipients(vec![input]);
        let socket = transport.dedicated_unreliable_sender().unwrap();
        for target in grouped.into_iter().flatten() {
            send_target(&socket, &peers, &counters, target);
        }
        assert_eq!(counters.send_errors.load(Ordering::Relaxed), 2);
        assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        transport.shutdown();
    }

    #[tokio::test]
    async fn cancelled_inbox_wait_releases_reserved_recipient_work() {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (session, _) = connect(&transport, &mut events, 1).await;
        let peers = DashMap::new();
        admit(&peers, &session);
        let pending = peers.get(&session.peer_id()).unwrap().scene_pending.clone();
        let (sender, mut receiver) = mpsc::channel(1);
        let relay = Arc::new(SceneRelay {
            peer_queue_limit: 70,
            roster: Mutex::new(Arc::new(Vec::new())),
            sender: Mutex::new(Some(sender)),
            threads: Mutex::new(Vec::new()),
            counters: Arc::new(Counters::default()),
        });
        relay
            .enqueue(
                Bytes::from_static(b"first"),
                snapshot_recipients(&peers, u16::MAX),
            )
            .await
            .unwrap();
        let second_recipients = snapshot_recipients(&peers, u16::MAX);
        let owned = relay.clone();
        let second = tokio::spawn(async move {
            owned
                .enqueue(Bytes::from_static(b"second"), second_recipients)
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(pending.load(Ordering::Relaxed), 2);
        assert_eq!(relay.snapshot().pending_recipient_messages, 2);
        second.abort();
        assert!(second.await.unwrap_err().is_cancelled());
        assert_eq!(pending.load(Ordering::Relaxed), 1);
        drop(receiver.recv().await.unwrap());
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        assert_eq!(relay.snapshot().pending_recipient_messages, 0);
        transport.shutdown();
    }

    #[test]
    fn disabled_and_ineligible_paths_do_not_enter_batching() {
        assert_eq!(peer_queue_limit(None).unwrap(), 0);
        assert_eq!(peer_queue_limit(Some("0")).unwrap(), 0);
        assert_eq!(peer_queue_limit(Some("71")).unwrap(), 71);
        assert!(peer_queue_limit(Some("-1")).is_err());
        assert!(peer_queue_limit(Some("garbage")).is_err());
        assert!(batch_interval(None).unwrap().is_none());
        assert!(batch_interval(Some("0")).unwrap().is_none());
        for millis in 1..=3 {
            assert_eq!(
                batch_interval(Some(&millis.to_string())).unwrap(),
                Some(Duration::from_millis(millis))
            );
        }
        assert!(batch_interval(Some("4")).is_err());
        assert!(batch_interval(Some("garbage")).is_err());
        assert!(eligible(channels::SCENE, DeliveryMethod::Unreliable, &[]));
        for delivery in [
            DeliveryMethod::ReliableOrdered,
            DeliveryMethod::ReliableUnordered,
            DeliveryMethod::Sequenced,
        ] {
            assert!(!eligible(channels::SCENE, delivery, &[]));
        }
        assert!(!eligible(
            channels::DIRECT_SCENE_SERVER,
            DeliveryMethod::Unreliable,
            &[]
        ));
        assert!(!eligible(channels::SCENE, DeliveryMethod::Unreliable, &[1]));
    }

    #[tokio::test]
    async fn packing_conserves_each_envelope_and_excludes_source_in_both_formats() {
        for compact in [false, true] {
            let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            transport.set_compact_merge_send(compact);
            let (source_a, socket_a) = connect(&transport, &mut events, 1).await;
            let (source_b, socket_b) = connect(&transport, &mut events, 2).await;
            let (observer, socket_observer) = connect(&transport, &mut events, 3).await;
            let peers = Arc::new(DashMap::new());
            for session in [&source_a, &source_b, &observer] {
                admit(&peers, session);
            }
            let relay =
                SceneRelay::start(&transport, peers.clone(), Duration::from_millis(3), 70).unwrap();
            let mut expected_a = Vec::new();
            let mut expected_b = Vec::new();
            let mut expected_observer = Vec::new();
            for index in 0..40u8 {
                let source = if index % 2 == 0 { &source_a } else { &source_b };
                let mut writer = NetWriter::new();
                ServerSceneDataMessage {
                    player_id: source.peer_id(),
                    scene_data_message: RemoteSceneDataMessage {
                        message_index: 60000,
                        payload: vec![index; 128],
                    },
                }
                .serialize(&mut writer)
                .unwrap();
                let bytes = writer.into_vec();
                expected_observer.push(bytes.clone());
                if source.same_connection(&source_a) {
                    expected_b.push(bytes.clone());
                } else {
                    expected_a.push(bytes.clone());
                }
                relay
                    .enqueue(
                        Bytes::from(bytes),
                        snapshot_recipients(&peers, source.peer_id()),
                    )
                    .await
                    .unwrap();
            }
            timeout(Duration::from_secs(2), relay.drain())
                .await
                .unwrap()
                .unwrap();
            for (socket, mut expected) in [
                (&socket_a, expected_a),
                (&socket_b, expected_b),
                (&socket_observer, expected_observer),
            ] {
                expected.sort();
                let (actual, merged) = receive(socket, expected.len()).await;
                assert_eq!(actual, expected);
                assert!(
                    merged,
                    "multiple scene messages must use merged transport framing"
                );
            }
            let counters = relay.snapshot();
            assert_eq!(counters.enqueued_messages, 40);
            assert_eq!(counters.dequeued_messages, 40);
            assert_eq!(counters.attempted_recipient_messages, 80);
            assert!(counters.sent_datagrams < counters.attempted_recipient_messages);
            assert_eq!(counters.rejected_recipient_messages, 0);
            assert_eq!(counters.admitted_recipient_messages, 80);
            assert_eq!(counters.pending_recipient_messages, 0);
            assert_eq!(
                counters.stale_recipient_messages + counters.enqueue_errors + counters.send_errors,
                0
            );
            assert!(relay
                .enqueue(
                    Bytes::from_static(b"closed"),
                    snapshot_recipients(&peers, source_a.peer_id())
                )
                .await
                .is_err());
            assert!(relay.threads.lock().is_empty());
            transport.shutdown();
        }
    }

    #[tokio::test]
    async fn session_replacement_cannot_redirect_queued_messages() {
        let (old_transport, mut old_events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (old, _old_socket) = connect(&old_transport, &mut old_events, 1).await;
        let (replacement_transport, mut events) =
            TransportHandle::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
        let (replacement, socket) = connect(&replacement_transport, &mut events, 2).await;
        assert_eq!(old.peer_id(), replacement.peer_id());
        let peers = DashMap::new();
        admit(&peers, &replacement);
        let counters = new_counters();
        let old_pending = Arc::new(AtomicU64::new(0));
        let new_pending = peers
            .get(&replacement.peer_id())
            .unwrap()
            .scene_pending
            .clone();
        let mut grouped = group_recipients(vec![
            reserved_input(b"old-session", old, old_pending.clone(), counters.clone()),
            reserved_input(
                b"new-session",
                replacement,
                new_pending.clone(),
                counters.clone(),
            ),
        ]);
        let targets = &mut grouped[0];
        assert_eq!(
            targets.len(),
            2,
            "distinct incarnations cannot share a target batch"
        );
        let sender = replacement_transport.dedicated_unreliable_sender().unwrap();
        for target in targets.drain(..) {
            send_target(&sender, &peers, &counters, target);
        }
        let (received, _) = receive(&socket, 1).await;
        assert_eq!(received, vec![b"new-session".to_vec()]);
        assert_eq!(counters.stale.load(Ordering::Relaxed), 1);
        assert_eq!(counters.attempted.load(Ordering::Relaxed), 1);
        assert_eq!(old_pending.load(Ordering::Relaxed), 0);
        assert_eq!(new_pending.load(Ordering::Relaxed), 0);
        assert_eq!(counters.pending.load(Ordering::Relaxed), 0);
        old_transport.shutdown();
        replacement_transport.shutdown();
    }

    #[tokio::test]
    async fn full_inbox_waits_for_capacity_without_discarding_messages() {
        let (sender, mut receiver) = mpsc::channel(1);
        let relay = Arc::new(SceneRelay {
            peer_queue_limit: 0,
            roster: Mutex::new(Arc::new(Vec::new())),
            sender: Mutex::new(Some(sender)),
            threads: Mutex::new(Vec::new()),
            counters: Arc::new(Counters::default()),
        });
        relay
            .enqueue(Bytes::from_static(b"first"), Vec::new())
            .await
            .unwrap();
        let owned = relay.clone();
        let second = tokio::spawn(async move {
            owned
                .enqueue(Bytes::from_static(b"second"), Vec::new())
                .await
        });
        tokio::task::yield_now().await;
        assert!(!second.is_finished());
        assert_eq!(relay.snapshot().queue_backpressure, 1);
        assert_eq!(receiver.recv().await.unwrap().payload.as_ref(), b"first");
        second.await.unwrap().unwrap();
        assert_eq!(receiver.recv().await.unwrap().payload.as_ref(), b"second");
        assert_eq!(relay.snapshot().enqueued_messages, 2);
        relay.drain().await.unwrap();
        assert!(receiver.recv().await.is_none());
    }
}
