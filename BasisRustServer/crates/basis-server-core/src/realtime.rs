//! Independent bounded admission and OS threads for voice and avatar uplinks.
use super::*;
use basis_transport::PeerSession;
use std::{collections::VecDeque, thread};

const VOICE_BATCH_INTERVAL: Duration = Duration::from_millis(10);
// Allow a short scheduling burst across both bounded stages, without retaining
// seconds of audio or discarding frames still useful to a voice jitter buffer.
const VOICE_MAX_AGE: Duration = Duration::from_millis(100);
const VOICE_FRAMES_PER_SENDER: usize = 3;
const VOICE_BATCHES_PER_LANE: usize = 5;
const MAX_VOICE_PAYLOAD: usize = 4096;
const VOICE_SEND_QUANTUM: usize = 32;
const DENSE_VOICE_SEND_QUANTUM: usize = 2 * VOICE_SEND_QUANTUM;

// A typical MTU holds about 16 speech frames. At high fanout, gather up
// to one 20 ms Opus frame period and pack the longer turn together. Using
// the same threshold for either window gives hysteresis as traffic falls.
fn voice_batch_interval(deliveries: u64, sessions: usize) -> Duration {
    if sessions != 0 && deliveries / sessions as u64 >= 16 {
        VOICE_BATCH_INTERVAL * 2
    } else {
        VOICE_BATCH_INTERVAL
    }
}

struct Input {
    session: PeerSession,
    voice_recipients: Option<Arc<Vec<PeerSession>>>,
    channel: u8,
    delivery: DeliveryMethod,
    payload: Bytes,
    received: Instant,
    arrival_order: u64,
}

#[derive(Default)]
struct VoiceInbox {
    pending: Mutex<HashMap<PeerId, VecDeque<Input>>>,
    received: AtomicU64,
    replaced: AtomicU64,
    expired: AtomicU64,
    handed_off: AtomicU64,
}

impl VoiceInbox {
    fn push(&self, peer: PeerId, input: Input) {
        self.received.fetch_add(1, Ordering::Relaxed);
        let mut pending = self.pending.lock();
        let queue = pending.entry(peer).or_default();
        if queue
            .front()
            .is_some_and(|old| !old.session.same_connection(&input.session))
        {
            queue.clear();
        }
        if queue.len() == VOICE_FRAMES_PER_SENDER {
            queue.pop_front();
            self.replaced.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(input);
    }

    fn drain(&self, now: Instant) -> Vec<(PeerId, Vec<Input>)> {
        std::mem::take(&mut *self.pending.lock())
            .into_iter()
            .filter_map(|(peer, queue)| {
                let frames = queue
                    .into_iter()
                    .filter(|input| {
                        let fresh = now.saturating_duration_since(input.received) <= VOICE_MAX_AGE;
                        if !fresh {
                            self.expired.fetch_add(1, Ordering::Relaxed);
                        }
                        fresh
                    })
                    .collect::<Vec<_>>();
                (!frames.is_empty()).then_some((peer, frames))
            })
            .collect()
    }
}

#[derive(Default)]
struct AvatarPending {
    high_pose: Option<Input>,
    pose: Option<Input>,
    delta: Option<Input>,
}

impl AvatarPending {
    fn push(&mut self, input: Input) -> (u64, u64) {
        let mut coalesced = 0;
        let mut rejected = 0;
        let previous = self
            .high_pose
            .as_ref()
            .or(self.pose.as_ref())
            .or(self.delta.as_ref());
        if previous.is_some_and(|old| !old.session.same_connection(&input.session)) {
            rejected = self.len() as u64;
            *self = Self::default();
        }
        if input.channel != channels::DELTA_AVATAR {
            if channels::quality_from_channel(input.channel) == BitQuality::High as u8 {
                // Keep the delta baseline even when a lower-quality pose follows it.
                coalesced += self.high_pose.replace(input).is_some() as u64;
                coalesced += self.delta.take().is_some() as u64;
            } else {
                // Coalesce lower-quality poses independently of the HIGH baseline.
                coalesced += self.pose.replace(input).is_some() as u64;
            }
        } else {
            // Deltas reference the full keyframe, never the preceding delta.
            coalesced += self.delta.replace(input).is_some() as u64;
        }
        (coalesced, rejected)
    }

    fn len(&self) -> usize {
        self.high_pose.is_some() as usize
            + self.pose.is_some() as usize
            + self.delta.is_some() as usize
    }

    fn into_inputs(self) -> impl Iterator<Item = Input> {
        let mut slots = [self.high_pose, self.pose, self.delta];
        slots.sort_unstable_by_key(|slot| slot.as_ref().map(|input| input.arrival_order));
        slots.into_iter().flatten()
    }
}

struct VoiceGroup {
    peer: PeerId,
    session: PeerSession,
    channel: u8,
    voice_recipients: Option<Arc<Vec<PeerSession>>>,
    targets: Vec<Vec<PeerId>>,
    frames: Vec<(u8, Bytes, Instant)>,
}

#[derive(Default)]
struct VoiceBatch {
    groups: Vec<VoiceGroup>,
    sessions: HashMap<PeerId, PeerSession>,
}

#[derive(Default)]
struct SendLane {
    pending: Mutex<VecDeque<Arc<VoiceBatch>>>,
    wake: parking_lot::Condvar,
    replaced: AtomicU64,
    datagrams: AtomicU64,
    expired_deliveries: AtomicU64,
}

impl SendLane {
    fn push(&self, batch: Arc<VoiceBatch>) {
        let mut pending = self.pending.lock();
        if pending.len() == VOICE_BATCHES_PER_LANE {
            pending.pop_front();
            self.replaced.fetch_add(1, Ordering::Relaxed);
        }
        pending.push_back(batch);
        drop(pending);
        self.wake.notify_one();
    }
}

pub(super) fn voice_allowed(state: &ServerState, peer: PeerId, shout: bool) -> bool {
    state.authenticated_peers.contains_key(&peer)
        && !admin_runtime::is_voice_muted(state, peer)
        && (!shout || state.admin_runtime.is_announcing(peer))
        && (!state.global_state.read().voice_chat_locked
            || peer_has_permission(
                state,
                peer,
                basis_server_permissions::nodes::VOICE_LOCK_BYPASS,
            ))
}

fn voice_sender_is_current(
    state: &ServerState,
    peer: PeerId,
    session: &PeerSession,
    shout: bool,
) -> bool {
    state.transport.is_current_session(session) && voice_allowed(state, peer, shout)
}

fn same_recipients(
    captured: Option<&Arc<Vec<PeerSession>>>,
    current: Option<&Arc<Vec<PeerSession>>>,
) -> bool {
    captured
        .zip(current)
        .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
}

fn dense_voice_enabled(transport: &TransportHandle) -> bool {
    cfg!(target_os = "linux") && transport.compact_merge_send()
}

#[cfg(test)]
fn admit_upload(
    peers: &DashMap<PeerId, ConnectedPeer>,
    budget: &upload_budget::UploadBudget,
    peer: PeerId,
    session: &PeerSession,
    bytes: usize,
    delivery: DeliveryMethod,
) -> bool {
    let bucket = peers.get(&peer).and_then(|connected| {
        connected
            .session
            .as_ref()
            .filter(|current| current.same_connection(session))
            .map(|_| connected.upload_bucket.clone())
    });
    bucket.is_some_and(|bucket| budget.admit(&bucket, bytes, delivery))
}

pub(super) fn start(state: &ServerState) -> Result<Vec<thread::JoinHandle<()>>> {
    let voice = Arc::new(VoiceInbox::default());
    let avatars = Arc::new(Mutex::new(HashMap::<PeerId, AvatarPending>::new()));
    let avatar_wake = Arc::new(parking_lot::Condvar::new());
    let logical_processors = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let lane_count = std::env::var("BASIS_VOICE_SEND_WORKERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|count| *count > 0)
        .unwrap_or_else(|| (logical_processors / 2).max(1))
        .clamp(1, logical_processors.min(16));
    let lanes = (0..lane_count)
        .map(|_| Arc::new(SendLane::default()))
        .collect::<Vec<_>>();
    let mut threads = Vec::new();
    // Retain partially started threads in the lifecycle owner if a later spawn fails.
    let started = (|| -> Result<()> {
        for (index, lane) in lanes.iter().enumerate() {
            let lane = lane.clone();
            let state = state.clone();
            let sender = state.transport.dedicated_unreliable_sender()?;
            threads.push(
                thread::Builder::new()
                    .name(format!("BSR-VoiceSend-{index}"))
                    .spawn(move || {
                        send_loop(&state, &sender, &lane, index);
                    })?,
            );
        }
        let coordinator_state = state.clone();
        let coordinator_voice = voice.clone();
        threads.push(
            thread::Builder::new()
                .name("BSR-VoiceBatch".into())
                .spawn(move || {
                    voice_loop(&coordinator_state, &coordinator_voice, &lanes);
                })?,
        );
        let avatar_state = state.clone();
        let avatar_input = avatars.clone();
        let avatar_input_wake = avatar_wake.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        threads.push(
            thread::Builder::new()
                .name("BSR-AvatarInput".into())
                .spawn(move || {
                    let mut batch = HashMap::new();
                    while !avatar_state.shutdown.load(Ordering::Relaxed) {
                        avatar_state.avatar_sync.poll_memory_reclaim();
                        {
                            let mut pending = avatar_input.lock();
                            if pending.is_empty() {
                                avatar_input_wake.wait_for(&mut pending, Duration::from_millis(50));
                            }
                            std::mem::swap(&mut batch, &mut *pending);
                        }
                        if batch.is_empty() {
                            continue;
                        }
                        for (peer, pending) in batch.drain() {
                            for input in pending.into_inputs() {
                                let Some(_lease) = input.session.try_read_lease() else {
                                    avatar_state
                                        .statistics
                                        .avatar_rejected
                                        .fetch_add(1, Ordering::Relaxed);
                                    continue;
                                };
                                if !avatar_state.transport.is_current_session(&input.session)
                                    || !avatar_state.authenticated_peers.contains_key(&peer)
                                {
                                    avatar_state
                                        .statistics
                                        .avatar_rejected
                                        .fetch_add(1, Ordering::Relaxed);
                                    continue;
                                }
                                if let Err(error) = runtime.block_on(handle_message(
                                    &avatar_state,
                                    peer,
                                    Some(&input.session),
                                    input.channel,
                                    input.delivery,
                                    input.payload,
                                    false,
                                    true,
                                    true,
                                )) {
                                    // Handled avatar rejections return Ok; only
                                    // failures escaping processing reach this path.
                                    avatar_state
                                        .statistics
                                        .avatar_rejected
                                        .fetch_add(1, Ordering::Relaxed);
                                    warn!("avatar input failed: {error:#}");
                                }
                            }
                        }
                        // Batch brief arrival bursts rather than futex-waking on every datagram.
                        thread::sleep(Duration::from_millis(1));
                    }
                })?,
        );
        Ok(())
    })();
    if let Err(error) = started {
        state.realtime_threads.lock().extend(threads);
        return Err(error);
    }
    let authenticated = state.authenticated_peers.clone();
    let configured_voice = state.voice_recipient_sessions.clone();
    let statistics = state.statistics.clone();
    let upload_budget = state.upload_budget.clone();
    let next_arrival_order = Arc::new(AtomicU64::new(0));
    let input_arrival_order = Arc::clone(&next_arrival_order);
    state
        .transport
        .set_realtime_handler(Some(Arc::new(move |event, session| {
            let ServerEvent::Message {
                peer,
                channel,
                delivery,
                payload,
                ..
            } = event
            else {
                return false;
            };
            let is_voice = matches!(
                *channel,
                channels::VOICE | channels::VOICE_LARGE | channels::SHOUT_VOICE
            );
            if (!is_voice && !is_avatar_input(event)) || !upload_budget::best_effort(*delivery) {
                // Reliable data uses the async handler, including explicit disconnect
                // on admission rejection. It must not be silently coalesced here.
                return false;
            }
            if is_voice || is_avatar_input(event) {
                statistics.inbound_packets.fetch_add(1, Ordering::Relaxed);
            }
            if is_avatar_input(event) {
                statistics.avatar_received.fetch_add(1, Ordering::Relaxed);
            }
            // Do not allocate queues for unauthenticated senders.
            let Some(upload_bucket) = authenticated.get(peer).and_then(|connected| {
                connected
                    .session
                    .as_ref()
                    .filter(|current| current.same_connection(&session))
                    .map(|_| connected.upload_bucket.clone())
            }) else {
                if is_voice {
                    statistics.voice_rejected.fetch_add(1, Ordering::Relaxed);
                }
                if is_avatar_input(event) {
                    statistics.avatar_rejected.fetch_add(1, Ordering::Relaxed);
                }
                return true;
            };
            if is_voice && (payload.is_empty() || payload.len() > MAX_VOICE_PAYLOAD) {
                statistics.voice_rejected.fetch_add(1, Ordering::Relaxed);
                return true;
            }
            if !upload_budget.admit(&upload_bucket, payload.len(), *delivery) {
                if is_avatar_input(event) {
                    statistics.avatar_rejected.fetch_add(1, Ordering::Relaxed);
                }
                return true;
            }
            let voice_recipients = if is_voice && *channel != channels::SHOUT_VOICE {
                let Some(configured) = configured_voice.get(peer).map(|p| p.clone()) else {
                    return true;
                };
                if configured.is_empty() {
                    return true;
                }
                Some(configured)
            } else {
                None
            };
            let input = Input {
                session,
                voice_recipients,
                channel: *channel,
                delivery: *delivery,
                payload: payload.clone(),
                received: Instant::now(),
                arrival_order: 0,
            };
            if is_voice {
                voice.push(*peer, input);
            } else {
                let mut avatars = avatars.lock();
                let was_empty = avatars.is_empty();
                let mut input = input;
                input.arrival_order = input_arrival_order.fetch_add(1, Ordering::Relaxed);
                let (coalesced, rejected) = avatars.entry(*peer).or_default().push(input);
                drop(avatars);
                if was_empty {
                    avatar_wake.notify_one();
                }
                statistics
                    .avatar_coalesced
                    .fetch_add(coalesced, Ordering::Relaxed);
                statistics
                    .avatar_rejected
                    .fetch_add(rejected, Ordering::Relaxed);
            }
            true
        })));
    info!("realtime processing: dedicated voice batch thread, {lane_count} voice send threads, avatar input thread");
    Ok(threads)
}

fn is_avatar_input(event: &ServerEvent) -> bool {
    is_high_frequency_inline_event(event)
        || matches!(event,
        ServerEvent::Message { channel: channels::DELTA_AVATAR, payload, .. }
        if payload.first().is_none_or(|header| header & channels::DELTA_HEADER_CONTROL_BIT == 0))
}

fn voice_loop(state: &ServerState, inbox: &VoiceInbox, lanes: &[Arc<SendLane>]) {
    let _priority = set_voice_thread_priority();
    let mut csv = std::env::var_os("BASIS_VOICE_SERVER_DIAGNOSTIC_CSV")
        .and_then(|path| std::fs::File::create(path).ok())
        .map(std::io::BufWriter::new);
    if let Some(file) = &mut csv {
        let _ = writeln!(file, "unix_seconds,received,replaced,expired,handed_off,pending_frames,lane_replacements,sent_datagrams,expired_deliveries");
    }
    let mut report = Instant::now();
    while !state.shutdown.load(Ordering::Relaxed) {
        state.avatar_sync.poll_memory_reclaim();
        let started = Instant::now();
        let mut groups = Vec::new();
        let mut deliveries = 0u64;
        let inputs = inbox.drain(started);
        // Capture recipient incarnations once per batch, rather than cloning a connection
        // for every sender/recipient pair. Send lanes validate them again at dispatch.
        let sessions = if inputs.is_empty() {
            HashMap::new()
        } else {
            state
                .authenticated_peers
                .iter()
                .filter_map(|peer| {
                    state
                        .transport
                        .peer_session(*peer.key())
                        .map(|session| (*peer.key(), session))
                })
                .collect::<HashMap<_, _>>()
        };
        for (peer, inputs) in inputs {
            // VoiceInbox clears old frames on a connection change. Validate the
            // sender once per kind and compare each capture to the same snapshot.
            for shout in [false, true] {
                if !voice_sender_is_current(state, peer, &inputs[0].session, shout) {
                    continue;
                }
                let configured = if shout {
                    None
                } else {
                    state.voice_recipient_sessions.get(&peer).map(|p| p.clone())
                };
                let selected = inputs
                    .iter()
                    .filter(|i| {
                        (i.channel == channels::SHOUT_VOICE) == shout
                            && (shout
                                || same_recipients(
                                    i.voice_recipients.as_ref(),
                                    configured.as_ref(),
                                ))
                    })
                    .collect::<Vec<_>>();
                let Some(first) = selected.first() else {
                    continue;
                };
                let mut targets = vec![Vec::new(); lanes.len()];
                let mut add = |id: PeerId| {
                    if id != peer {
                        targets[id as usize % lanes.len()].push(id);
                    }
                };
                if shout {
                    for &id in sessions.keys() {
                        add(id);
                    }
                } else if let Some(recipients) = configured.as_ref() {
                    for recipient in recipients.iter() {
                        let id = recipient.peer_id();
                        if sessions
                            .get(&id)
                            .is_some_and(|live| live.same_connection(recipient))
                        {
                            // Send lanes check P2P offload immediately before relay.
                            add(id);
                        }
                    }
                }
                let large = shout || peer > u8::MAX as u16;
                let channel = if shout {
                    channels::SHOUT_VOICE
                } else if large {
                    channels::VOICE_LARGE
                } else {
                    channels::VOICE
                };
                let frames = selected
                    .iter()
                    .map(|input| {
                        let mut writer = NetWriter::with_capacity(
                            input.payload.len() + if large { 2 } else { 1 },
                        );
                        ServerAudioSegmentMessage::serialize_borrowed(
                            &mut writer,
                            peer,
                            &input.payload,
                            large,
                        );
                        (channel, Bytes::from(writer.into_vec()), input.received)
                    })
                    .collect::<Vec<_>>();
                inbox
                    .handed_off
                    .fetch_add(frames.len() as u64, Ordering::Relaxed);
                deliveries +=
                    frames.len() as u64 * targets.iter().map(Vec::len).sum::<usize>() as u64;
                groups.push(VoiceGroup {
                    peer,
                    session: first.session.clone(),
                    channel,
                    voice_recipients: configured,
                    targets,
                    frames,
                });
            }
        }
        let interval = if dense_voice_enabled(&state.transport) {
            voice_batch_interval(deliveries, sessions.len())
        } else {
            VOICE_BATCH_INTERVAL
        };
        if !groups.is_empty() {
            let batch = Arc::new(VoiceBatch { groups, sessions });
            for lane in lanes {
                lane.push(batch.clone());
            }
        }
        if report.elapsed() >= Duration::from_secs(1) {
            if let Some(file) = &mut csv {
                let pending = inbox
                    .pending
                    .lock()
                    .values()
                    .map(VecDeque::len)
                    .sum::<usize>();
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                let replacements: u64 = lanes
                    .iter()
                    .map(|l| l.replaced.load(Ordering::Relaxed))
                    .sum();
                let datagrams: u64 = lanes
                    .iter()
                    .map(|l| l.datagrams.load(Ordering::Relaxed))
                    .sum();
                let expired_deliveries: u64 = lanes
                    .iter()
                    .map(|l| l.expired_deliveries.load(Ordering::Relaxed))
                    .sum();
                let _ = writeln!(
                    file,
                    "{now},{},{},{},{},{pending},{replacements},{datagrams},{expired_deliveries}",
                    inbox.received.load(Ordering::Relaxed),
                    inbox.replaced.load(Ordering::Relaxed),
                    inbox.expired.load(Ordering::Relaxed),
                    inbox.handed_off.load(Ordering::Relaxed)
                );
                let _ = file.flush();
            }
            report = Instant::now();
        }
        if let Some(rest) = interval.checked_sub(started.elapsed()) {
            thread::sleep(rest);
        }
    }
}

struct RecipientSendSlot {
    session: Option<PeerSession>,
    packets: Vec<usize>,
    offset: usize,
    batch: u64,
}

fn send_loop(state: &ServerState, transport: &TransportHandle, lane: &SendLane, index: usize) {
    let _priority = set_voice_thread_priority();
    // Reuse compact per-recipient buffers without reserving storage for all 65,536 IDs.
    // One lane exclusively owns every recipient's voice order.
    let mut slot_index = rustc_hash::FxHashMap::<PeerId, usize>::default();
    let mut slots = Vec::<RecipientSendSlot>::new();
    let mut active_slots = Vec::<usize>::new();
    let mut batch_number = 0u64;
    let mut dispatch_cursor = 0usize;
    let mut buffers_used = false;
    while !state.shutdown.load(Ordering::Relaxed) {
        state.avatar_sync.poll_memory_reclaim();
        let batches = {
            let mut pending = lane.pending.lock();
            if pending.is_empty() {
                lane.wake.wait_for(&mut pending, VOICE_BATCH_INTERVAL);
            }
            let take = pending.len().min(2);
            pending.drain(..take).collect::<Vec<_>>()
        };
        if batches.is_empty() {
            if buffers_used && state.authenticated_peers.is_empty() {
                slot_index.clear();
                slot_index.shrink_to_fit();
                slots.clear();
                slots.shrink_to_fit();
                active_slots.shrink_to_fit();
                buffers_used = false;
            }
            continue;
        }
        buffers_used = true;
        // The immutable batch owns each encoded payload for the entire flush.
        // Recipient lists keep indices, avoiding millions of shared refcount
        // updates and retaining one encoded copy of each source frame.
        let mut frame_refs = Vec::new();
        active_slots.clear();
        // Fold scheduling bursts into one MTU-packed flush instead of discarding the
        // previous batch. Both queued batches and audio age still have hard limits.
        for batch in &batches {
            batch_number += 1;
            for group in &batch.groups {
                let now = Instant::now();
                let expired = group
                    .frames
                    .iter()
                    .filter(|(_, _, received)| {
                        now.saturating_duration_since(*received) > VOICE_MAX_AGE
                    })
                    .count();
                lane.expired_deliveries.fetch_add(
                    (expired * group.targets[index].len()) as u64,
                    Ordering::Relaxed,
                );
                if expired == group.frames.len() {
                    continue;
                }
                let shout = group.channel == channels::SHOUT_VOICE;
                if !voice_sender_is_current(state, group.peer, &group.session, shout)
                    || (!shout
                        && !same_recipients(
                            group.voice_recipients.as_ref(),
                            state.voice_recipient_sessions.get(&group.peer).as_deref(),
                        ))
                {
                    continue;
                }
                let first_frame = frame_refs.len();
                for frame in &group.frames {
                    if now.saturating_duration_since(frame.2) <= VOICE_MAX_AGE {
                        frame_refs.push(frame);
                    }
                }
                for recipient in &group.targets[index] {
                    if !should_relay(group.channel, || {
                        state.p2p_broker.is_offloaded(group.peer, *recipient)
                    }) {
                        continue;
                    }
                    let slot_idx = *slot_index.entry(*recipient).or_insert_with(|| {
                        let next = slots.len();
                        slots.push(RecipientSendSlot {
                            session: None,
                            packets: Vec::new(),
                            offset: 0,
                            batch: 0,
                        });
                        next
                    });
                    let slot = &mut slots[slot_idx];
                    if slot.batch != batch_number {
                        let session = &batch.sessions[recipient];
                        if slot
                            .session
                            .as_ref()
                            .is_some_and(|previous| !previous.same_connection(session))
                        {
                            slot.packets.clear();
                        }
                        if slot.session.is_none() {
                            active_slots.push(slot_idx);
                        }
                        slot.session = Some(session.clone());
                        slot.batch = batch_number;
                    }
                    slot.packets.extend(first_frame..frame_refs.len());
                }
            }
        }
        if !active_slots.is_empty() {
            let start = dispatch_cursor % active_slots.len();
            active_slots.rotate_left(start);
            dispatch_cursor = dispatch_cursor.wrapping_add(1);
        }
        for &slot_idx in &active_slots {
            slots[slot_idx].offset = 0;
        }
        // Let compact sends pack a full room of small speech frames without
        // splitting at 32. Keep short turns for large payloads and legacy sends.
        let turn = if frame_refs.len() > VOICE_SEND_QUANTUM
            && dense_voice_enabled(transport)
            && frame_refs.iter().all(|frame| frame.1.len() <= 255)
        {
            DENSE_VOICE_SEND_QUANTUM
        } else {
            VOICE_SEND_QUANTUM
        };
        // Small round-robin turns prevent a dense fanout from using the entire
        // audio deadline on the first recipients and starving the remaining ones.
        loop {
            let mut progressed = false;
            for &slot_idx in &active_slots {
                let slot = &mut slots[slot_idx];
                let offset = slot.offset;
                if offset == slot.packets.len() {
                    continue;
                }
                progressed = true;
                let end = (offset + turn).min(slot.packets.len());
                let now = Instant::now();
                let mut quantum = [(0u8, &[][..], None); DENSE_VOICE_SEND_QUANTUM];
                let mut quantum_len = 0usize;
                for &frame in &slot.packets[offset..end] {
                    let (channel, payload, received) = frame_refs[frame];
                    if now.saturating_duration_since(*received) <= VOICE_MAX_AGE {
                        quantum[quantum_len] = (*channel, payload.as_ref(), None);
                        quantum_len += 1;
                    }
                }
                lane.expired_deliveries
                    .fetch_add((end - offset - quantum_len) as u64, Ordering::Relaxed);
                let session = slot
                    .session
                    .as_ref()
                    .expect("active voice slot has captured session");
                match transport
                    .try_send_session_many_unreliable_packets(session, &quantum[..quantum_len])
                {
                    Ok(sent) => {
                        lane.datagrams.fetch_add(sent as u64, Ordering::Relaxed);
                    }
                    Err(error) => {
                        warn!("voice send failed: {error}");
                    }
                }
                slot.offset = end;
            }
            if !progressed || state.shutdown.load(Ordering::Relaxed) {
                break;
            }
        }
        for slot_idx in active_slots.drain(..) {
            let slot = &mut slots[slot_idx];
            slot.packets.clear();
            slot.session = None;
        }
    }
}

#[cfg(windows)]
struct VoiceThreadPriority(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
impl Drop for VoiceThreadPriority {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                windows_sys::Win32::System::Threading::AvRevertMmThreadCharacteristics(self.0);
            }
        }
    }
}

#[cfg(windows)]
fn set_voice_thread_priority() -> VoiceThreadPriority {
    use windows_sys::Win32::System::Threading::{
        AvSetMmThreadCharacteristicsW, AvSetMmThreadPriority, GetCurrentThread, SetThreadPriority,
        AVRT_PRIORITY_HIGH, THREAD_PRIORITY_HIGHEST,
    };
    // MMCSS reserves scheduling time for audio without using time-critical priority.
    // Fall back when the multimedia scheduler is unavailable on a headless host.
    let mut task_index = 0;
    let task_name = [65u16, 117, 100, 105, 111, 0]; // "Audio"
    let handle = unsafe { AvSetMmThreadCharacteristicsW(task_name.as_ptr(), &mut task_index) };
    unsafe {
        if handle.is_null() {
            SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_HIGHEST);
        } else {
            AvSetMmThreadPriority(handle, AVRT_PRIORITY_HIGH);
        }
    }
    VoiceThreadPriority(handle)
}

#[cfg(not(windows))]
struct VoiceThreadPriority;

#[cfg(not(windows))]
fn set_voice_thread_priority() -> VoiceThreadPriority {
    VoiceThreadPriority
}

#[cfg(test)]
mod tests {
    use super::*;
    use basis_transport::PacketProperty;
    use tokio::net::UdpSocket;

    async fn session() -> (TransportHandle, PeerId, PeerSession) {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut writer = NetWriter::new();
        writer.put_u8(PacketProperty::ConnectRequest as u8);
        writer.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
        writer.put_i64(1);
        writer.put_i32(0);
        writer.put_u8(16);
        writer.put_bytes(&[0; 16]);
        writer.put_bytes(b"test");
        socket
            .send_to(writer.as_slice(), transport.local_addr().unwrap())
            .await
            .unwrap();
        let ServerEvent::ConnectionRequest(request) =
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!("expected request")
        };
        let peer = transport.accept(&request).await.unwrap();
        let session = transport.peer_session(peer).unwrap();
        transport.shutdown();
        (transport, peer, session)
    }

    #[tokio::test]
    async fn uploads_are_charged_before_realtime_coalescing_and_reset_with_connection() {
        let (_, peer, session) = session().await;
        let peers = DashMap::new();
        let mut connected = crate::tests::test_connected_peer(peer);
        connected.session = Some(session.clone());
        let old_bucket = connected.upload_bucket.clone();
        peers.insert(peer, connected);
        let budget = upload_budget::UploadBudget::new(100);
        let inbox = VoiceInbox::default();
        let now = Instant::now();
        for sequence in 0..10 {
            if admit_upload(
                &peers,
                &budget,
                peer,
                &session,
                100,
                DeliveryMethod::Unreliable,
            ) {
                inbox.push(peer, input(&session, channels::VOICE, sequence, now));
            }
        }
        assert_eq!(inbox.received.load(Ordering::Relaxed), 2);
        assert_eq!(budget.snapshot().accepted_bytes, 200);
        assert_eq!(budget.snapshot().rejected_messages, 8);
        // A replacement ConnectedPeer owns a fresh bucket, even for a reused ID.
        let (_, replacement_peer, replacement_session) = self::session().await;
        assert_eq!(replacement_peer, peer);
        let mut replacement = crate::tests::test_connected_peer(peer);
        replacement.session = Some(replacement_session.clone());
        assert!(!Arc::ptr_eq(&old_bucket, &replacement.upload_bucket));
        peers.insert(peer, replacement);
        assert!(!admit_upload(
            &peers,
            &budget,
            peer,
            &session,
            1,
            DeliveryMethod::Unreliable
        ));
        assert!(admit_upload(
            &peers,
            &budget,
            peer,
            &replacement_session,
            200,
            DeliveryMethod::Sequenced
        ));
        assert_eq!(budget.snapshot().accepted_bytes, 400);
    }

    fn input(session: &PeerSession, channel: u8, sequence: u8, received: Instant) -> Input {
        Input {
            session: session.clone(),
            voice_recipients: None,
            channel,
            delivery: DeliveryMethod::Unreliable,
            payload: Bytes::from(vec![sequence, 0, 0]),
            received,
            arrival_order: sequence as u64,
        }
    }

    #[tokio::test]
    async fn voice_admission_is_bounded_and_preserves_recent_frame_order() {
        let (_, peer, session) = session().await;
        let inbox = VoiceInbox::default();
        let now = Instant::now();
        for sequence in 0..=255 {
            inbox.push(peer, input(&session, channels::VOICE, sequence, now));
        }
        assert_eq!(inbox.pending.lock()[&peer].len(), VOICE_FRAMES_PER_SENDER);
        let drained = inbox.drain(now);
        assert_eq!(
            drained[0]
                .1
                .iter()
                .map(|i| i.payload[0])
                .collect::<Vec<_>>(),
            [253, 254, 255]
        );
        assert_eq!(inbox.replaced.load(Ordering::Relaxed), 253);
        assert!(inbox.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn expired_voice_is_removed_instead_of_replayed() {
        let (_, peer, session) = session().await;
        let inbox = VoiceInbox::default();
        let now = Instant::now();
        inbox.push(
            peer,
            input(
                &session,
                channels::VOICE,
                1,
                now - VOICE_MAX_AGE - Duration::from_millis(1),
            ),
        );
        inbox.push(peer, input(&session, channels::VOICE, 2, now));
        assert_eq!(inbox.drain(now)[0].1.len(), 1);
        assert_eq!(inbox.expired.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_new_connection_clears_old_sender_frames() {
        let (_, peer, old) = session().await;
        let (_, new_peer, new) = session().await;
        assert_eq!(peer, new_peer);
        let inbox = VoiceInbox::default();
        let now = Instant::now();
        inbox.push(peer, input(&old, channels::VOICE, 1, now));
        inbox.push(peer, input(&new, channels::VOICE, 2, now));
        let queued = inbox.drain(now);
        assert_eq!(queued[0].1.len(), 1);
        assert_eq!(queued[0].1[0].payload[0], 2);
    }

    #[tokio::test]
    async fn avatar_coalescing_retains_baseline_before_latest_delta() {
        let (_, _, session) = session().await;
        let now = Instant::now();
        let mut pending = AvatarPending::default();
        pending.push(input(&session, channels::PLAYER_AVATAR_HIGH, 1, now));
        pending.push(input(&session, channels::DELTA_AVATAR, 2, now));
        pending.push(input(&session, channels::DELTA_AVATAR, 3, now));
        assert_eq!(pending.high_pose.as_ref().unwrap().payload[0], 1);
        assert_eq!(pending.delta.as_ref().unwrap().payload[0], 3);
        pending.push(input(&session, channels::PLAYER_AVATAR_HIGH, 4, now));
        assert!(pending.delta.is_none());
    }

    #[tokio::test]
    async fn avatar_pending_counts_replacements_and_rejects_old_session_inputs() {
        let (_, _, old_session) = session().await;
        let (_, _, new_session) = session().await;
        let now = Instant::now();
        let mut pending = AvatarPending::default();

        assert_eq!(
            pending.push(input(&old_session, channels::PLAYER_AVATAR_LOW, 1, now)),
            (0, 0)
        );
        assert_eq!(
            pending.push(input(&old_session, channels::PLAYER_AVATAR_LOW, 2, now)),
            (1, 0)
        );
        assert_eq!(
            pending.push(input(&old_session, channels::PLAYER_AVATAR_HIGH, 3, now)),
            (0, 0)
        );
        assert_eq!(
            pending.push(input(&old_session, channels::DELTA_AVATAR, 4, now)),
            (0, 0)
        );
        assert_eq!(
            pending.push(input(&old_session, channels::PLAYER_AVATAR_HIGH, 5, now)),
            (2, 0)
        );
        assert_eq!(
            pending.push(input(&new_session, channels::PLAYER_AVATAR_LOW, 6, now)),
            (0, 2)
        );
        assert_eq!(pending.len(), 1);
        assert_eq!(pending.pose.as_ref().unwrap().payload[0], 6);
    }

    #[tokio::test]
    async fn avatar_pending_preserves_admission_order_when_receive_times_tie() {
        let (_, _, session) = session().await;
        let now = Instant::now();
        let mut pending = AvatarPending::default();
        pending.push(input(&session, channels::PLAYER_AVATAR_LOW, 7, now));
        pending.push(input(&session, channels::PLAYER_AVATAR_HIGH, 8, now));

        let drained = pending.into_inputs().collect::<Vec<_>>();
        assert_eq!(
            drained.iter().map(|i| i.payload[0]).collect::<Vec<_>>(),
            [7, 8]
        );
        assert_eq!(
            drained.last().unwrap().channel,
            channels::PLAYER_AVATAR_HIGH
        );
    }

    #[tokio::test]
    async fn keyframe_control_requests_bypass_avatar_coalescing() {
        let (_transport, peer, session) = session().await;
        assert!(!is_avatar_input(&ServerEvent::Message {
            peer,
            session,
            channel: channels::DELTA_AVATAR,
            delivery: DeliveryMethod::ReliableOrdered,
            payload: Bytes::from_static(&[channels::DELTA_CONTROL_KEYFRAME_REQUEST, 2, 0]),
        }));
    }

    #[test]
    fn only_dense_voice_fanout_extends_the_next_batch() {
        assert_eq!(voice_batch_interval(0, 0), Duration::from_millis(10));
        assert_eq!(voice_batch_interval(6 * 599, 600), VOICE_BATCH_INTERVAL);
        assert_eq!(voice_batch_interval(60 * 20, 600), VOICE_BATCH_INTERVAL);
        assert_eq!(
            voice_batch_interval(16 * 600, 600),
            Duration::from_millis(20)
        );
        assert_eq!(
            voice_batch_interval(60 * 599, 600),
            Duration::from_millis(20)
        );
        assert_eq!(voice_batch_interval(0, 600), VOICE_BATCH_INTERVAL);
    }

    #[test]
    fn send_lane_keeps_a_fixed_number_of_pending_batches() {
        let lane = SendLane::default();
        for _ in 0..1000 {
            lane.push(Arc::new(VoiceBatch::default()));
        }
        assert_eq!(
            lane.replaced.load(Ordering::Relaxed),
            1000 - VOICE_BATCHES_PER_LANE as u64
        );
        assert_eq!(lane.pending.lock().len(), VOICE_BATCHES_PER_LANE);
    }

    #[test]
    fn offloaded_pair_keeps_spatial_voice_off_relay_but_relays_shout() {
        for channel in [channels::VOICE, channels::VOICE_LARGE, channels::AVATAR] {
            assert!(!should_relay(channel, || true));
            assert!(should_relay(channel, || false));
        }
        assert!(should_relay(channels::SHOUT_VOICE, || panic!(
            "shout must skip P2P lookup"
        )));
    }
}
