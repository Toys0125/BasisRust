//! Control, lifecycle, and ordered ingress. Each ordered lane grants a single
//! running handler per connection generation.
use super::*;
use crate::session_lifecycle::{flush_join_batches, JOIN_BATCH_FLUSH_INTERVAL};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod wire_tests;

pub(super) fn ordinary_worker_limit() -> usize {
    std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32)
}

pub(super) async fn event_loop(
    state: ServerState,
    events: mpsc::Receiver<ServerEvent>,
    ordered_events: mpsc::Receiver<OrderedEvent>,
    critical_events: mpsc::Receiver<OrderedEvent>,
    lifecycle_events: basis_transport::LifecycleEventReceivers,
    shutdown: oneshot::Receiver<()>,
) {
    event_loop_with_handler(
        state,
        events,
        ordered_events,
        critical_events,
        lifecycle_events,
        shutdown,
        |state, event| async move { handle_event(&state, event).await },
    )
    .await;
}

pub(super) async fn event_loop_with_handler<F, Fut>(
    state: ServerState,
    events: mpsc::Receiver<ServerEvent>,
    ordered_events: mpsc::Receiver<OrderedEvent>,
    critical_events: mpsc::Receiver<OrderedEvent>,
    lifecycle_events: basis_transport::LifecycleEventReceivers,
    mut shutdown: oneshot::Receiver<()>,
    handle: F,
) where
    F: Fn(ServerState, ServerEvent) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let worker_limit = ordinary_worker_limit();
    let mut ingress = IngressChannels::new(events, ordered_events, critical_events);
    let mut dispatcher = OrderedDispatcher::new(worker_limit);
    let handler = EventHandler {
        diagnostics: event_diagnostics::EventDiagnostics::start_from_env(
            &state,
            worker_limit + CRITICAL_WORKERS + 2 * LIFECYCLE_WORKERS_PER_CLASS,
        ),
        state,
        handle,
    };
    let state = &handler.state;
    let (lifecycle_stop, lifecycle_shutdown) = oneshot::channel();
    let lifecycle = tokio::spawn(lifecycle_loop(
        handler.clone(),
        lifecycle_events,
        lifecycle_shutdown,
    ));
    let mut join_flush = tokio::time::interval(JOIN_BATCH_FLUSH_INTERVAL);
    join_flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    join_flush.tick().await;
    let mut stopping = state.shutdown_signal();
    let stopped = stopping.wait();
    tokio::pin!(stopped);
    while !state.shutdown.load(Ordering::Acquire) {
        let capacity = dispatcher.capacity();
        let envelope = tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut stopped => break,
            Some(result) = dispatcher.handlers.join_next_with_id(), if !dispatcher.handlers.is_empty() => {
                dispatcher.complete(result);
                dispatcher.spawn_ready(|event, permit| handler.task(event, permit));
                continue;
            }
            _ = join_flush.tick() => {
                dispatcher.prune(&state.transport);
                if let Err(err) = flush_join_batches(state).await {
                    error!("join batch serialization failed: {err:#}");
                }
                continue;
            }
            event = ingress.recv(capacity) => match event {
                Some(event) => event,
                None => break,
            }
        };
        if let Some(diagnostics) = &handler.diagnostics {
            diagnostics.record_queue_depth(ingress.regular.len());
        }
        match &envelope.event {
            ServerEvent::Message {
                peer,
                session,
                channel,
                delivery: DeliveryMethod::ReliableOrdered,
                ..
            } => {
                if !state.transport.is_current_session(session) {
                    dispatcher.discard_session(session);
                    continue;
                }
                let key = dispatcher.lane_key((*peer, *channel), session);
                // Each envelope holds its transport admission from before ACK
                // until the handler finishes or this connection is retired.
                dispatcher.queue(*channel).enqueue(key, envelope);
                dispatcher.spawn_ready(|event, permit| handler.task(event, permit));
                continue;
            }
            ServerEvent::PeerDisconnected { session, .. } => dispatcher.discard_session(session),
            event if is_high_frequency_inline_event(event) => {
                if let Err(err) = (handler.handle)(state.clone(), envelope.event).await {
                    error!("server event failed: {err:#}");
                }
                continue;
            }
            _ => {}
        }
        let permit = dispatcher
            .workers
            .clone()
            .try_acquire_owned()
            .expect("ordinary ingress selected with worker capacity");
        dispatcher.handlers.spawn(handler.task(envelope, permit));
    }
    // Stop admission, then finish accepted handlers before final persistence.
    ingress.close();
    let _ = lifecycle_stop.send(());
    while !dispatcher.is_empty() {
        dispatcher.prune(&state.transport);
        dispatcher.spawn_ready(|event, permit| handler.task(event, permit));
        if let Some(result) = dispatcher.handlers.join_next_with_id().await {
            dispatcher.complete(result);
        }
    }
    if let Err(err) = lifecycle.await {
        warn!("lifecycle dispatcher failed to join: {err}");
    }
}

async fn lifecycle_loop<F, Fut>(
    handler: EventHandler<F>,
    mut events: basis_transport::LifecycleEventReceivers,
    mut shutdown: oneshot::Receiver<()>,
) where
    F: Fn(ServerState, ServerEvent) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let state = &handler.state;
    // Lease waits occupy only the disconnect class. Both live tasks and queued
    // events are bounded; no task is spawned merely to wait for a worker permit.
    let connections = Arc::new(Semaphore::new(LIFECYCLE_WORKERS_PER_CLASS));
    let disconnects = Arc::new(Semaphore::new(LIFECYCLE_WORKERS_PER_CLASS));
    let mut handlers = tokio::task::JoinSet::new();
    let mut open = [true, true];
    let mut stopping = state.shutdown_signal();
    let stopped = stopping.wait();
    tokio::pin!(stopped);
    while !state.shutdown.load(Ordering::Acquire) && open.iter().any(|open| *open) {
        let (event, workers) = tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut stopped => break,
            completed = handlers.join_next(), if !handlers.is_empty() => {
                if let Some(Err(err)) = completed {
                    warn!("lifecycle handler failed to join: {err}");
                }
                continue;
            }
            event = events.connections.recv(),
                if open[0] && connections.available_permits() > 0
                    && handlers.len() < LIFECYCLE_WORKERS_PER_CLASS * 2 => {
                match event {
                    Some(event) => (event, &connections),
                    None => { open[0] = false; continue; }
                }
            }
            event = events.disconnects.recv(),
                if open[1] && disconnects.available_permits() > 0
                    && handlers.len() < LIFECYCLE_WORKERS_PER_CLASS * 2 => {
                match event {
                    Some(event) => (event, &disconnects),
                    None => { open[1] = false; continue; }
                }
            }
        };
        let permit = workers
            .clone()
            .try_acquire_owned()
            .expect("lifecycle capacity selected");
        handlers.spawn(handler.task(event.into(), permit));
    }
    events.connections.close();
    events.disconnects.close();
    let mut drained = false;
    while !handlers.is_empty() || !drained {
        while !drained && handlers.len() < LIFECYCLE_WORKERS_PER_CLASS * 2 {
            let Ok(permit) = disconnects.clone().try_acquire_owned() else {
                break;
            };
            let Some(event) = events.disconnects.recv().await else {
                drained = true;
                break;
            };
            // Retirement already committed; finish cleanup before persistence.
            // Closed connection ingress admits no queued new requests.
            if matches!(event, ServerEvent::PeerDisconnected { .. }) {
                handlers.spawn(handler.task(event.into(), permit));
            }
        }
        if let Some(Err(err)) = handlers.join_next().await {
            warn!("lifecycle handler failed to join: {err}");
        }
    }
}

#[derive(Clone)]
struct EventHandler<F> {
    state: ServerState,
    diagnostics: Option<Arc<event_diagnostics::EventDiagnostics>>,
    handle: F,
}

impl<F, Fut> EventHandler<F>
where
    F: Fn(ServerState, ServerEvent) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    fn task(
        &self,
        envelope: OrderedEvent,
        permit: OwnedSemaphorePermit,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let OrderedEvent { event, admission } = envelope;
        let mut diagnostic_guard = self.diagnostics.as_ref().map(|d| d.spawned(&event));
        let state = self.state.clone();
        let handle = self.handle.clone();
        let task = async move {
            let _permit = permit;
            let _admission = admission;
            if let Some(guard) = &mut diagnostic_guard {
                guard.started();
            }
            if let Err(err) = handle(state, event).await {
                error!("server event failed: {err:#}");
            }
        };
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.record_task_size(std::mem::size_of_val(&task));
        }
        task
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct IngressAvailability {
    regular: bool,
    ordered: bool,
    critical: bool,
}

impl IngressAvailability {
    const ALL: Self = Self {
        regular: true,
        ordered: true,
        critical: true,
    };
}

struct IngressChannels {
    regular: mpsc::Receiver<ServerEvent>,
    ordered: mpsc::Receiver<OrderedEvent>,
    critical: mpsc::Receiver<OrderedEvent>,
    open: IngressAvailability,
}

impl IngressChannels {
    fn new(
        regular: mpsc::Receiver<ServerEvent>,
        ordered: mpsc::Receiver<OrderedEvent>,
        critical: mpsc::Receiver<OrderedEvent>,
    ) -> Self {
        Self {
            regular,
            ordered,
            critical,
            open: IngressAvailability::ALL,
        }
    }

    /// A closed class cannot stop the other two. A paused class retains its
    /// buffered events until handler completion frees capacity and repolls us.
    async fn recv(&mut self, capacity: IngressAvailability) -> Option<OrderedEvent> {
        while self.open != IngressAvailability::default() {
            tokio::select! {
                event = self.regular.recv(), if self.open.regular && capacity.regular => match event {
                    Some(event) => return Some(event.into()),
                    None => self.open.regular = false,
                },
                event = self.ordered.recv(), if self.open.ordered && capacity.ordered => match event {
                    Some(event) => return Some(event),
                    None => self.open.ordered = false,
                },
                event = self.critical.recv(), if self.open.critical && capacity.critical => match event {
                    Some(event) => return Some(event),
                    None => self.open.critical = false,
                },
                else => std::future::pending::<()>().await,
            }
        }
        None
    }

    fn close(&mut self) {
        self.regular.close();
        self.ordered.close();
        self.critical.close();
    }
}

const CRITICAL_WORKERS: usize = 2;
pub(super) const MAX_PENDING_ORDERED_EVENTS: usize = 4096;
pub(super) const MAX_CRITICAL_ORDERED_EVENTS: usize = 128;
pub(super) const MAX_LIFECYCLE_EVENTS: usize = 256;
const LIFECYCLE_WORKERS_PER_CLASS: usize = 2;
pub(super) const MAX_PENDING_ORDERED_PER_LANE: usize = 128;
pub(super) const MAX_PENDING_ORDERED_PER_PEER: usize = 256;
type OrderedLaneKey = (PeerId, u8, u64);

struct OrderedHandlerQueue<E = OrderedEvent> {
    lanes: HashMap<OrderedLaneKey, OrderedLane<E>>,
    ready: VecDeque<OrderedLaneKey>,
    pending: usize,
}

struct OrderedLane<E> {
    events: VecDeque<E>,
    running: bool,
}

impl<E> Default for OrderedHandlerQueue<E> {
    fn default() -> Self {
        Self {
            lanes: HashMap::new(),
            ready: VecDeque::new(),
            pending: 0,
        }
    }
}

impl<E> Default for OrderedLane<E> {
    fn default() -> Self {
        Self {
            events: VecDeque::new(),
            running: false,
        }
    }
}

impl<E> OrderedHandlerQueue<E> {
    // Every production envelope already owns its transport admission budget. Keep
    // accepted data until processing or session retirement; never drop an ACKed event
    // because a second layer disagrees about the session/lane key.
    fn enqueue(&mut self, key: OrderedLaneKey, event: E) {
        let lane = self.lanes.entry(key).or_default();
        if !lane.running && lane.events.is_empty() {
            self.ready.push_back(key);
        }
        lane.events.push_back(event);
        self.pending += 1;
    }

    fn start_next(&mut self) -> Option<(OrderedLaneKey, E)> {
        while let Some(key) = self.ready.pop_front() {
            let Some(lane) = self.lanes.get_mut(&key) else {
                continue;
            };
            if lane.running {
                continue;
            }
            let Some(event) = lane.events.pop_front() else {
                self.lanes.remove(&key);
                continue;
            };
            lane.running = true;
            self.pending -= 1;
            return Some((key, event));
        }
        None
    }

    fn complete(&mut self, key: OrderedLaneKey) {
        let Some(lane) = self.lanes.get_mut(&key) else {
            return;
        };
        lane.running = false;
        if lane.events.is_empty() {
            self.lanes.remove(&key);
        } else {
            self.ready.push_back(key);
        }
    }

    fn discard_matching(&mut self, mut matches: impl FnMut(&E) -> bool) {
        let keys: Vec<_> = self.lanes.keys().copied().collect();
        for key in keys {
            let lane = self.lanes.get_mut(&key).unwrap();
            let before = lane.events.len();
            lane.events.retain(|event| !matches(event));
            let removed = before - lane.events.len();
            let empty = lane.events.is_empty() && !lane.running;
            self.pending -= removed;
            if empty {
                self.lanes.remove(&key);
            }
        }
        self.compact_ready();
    }

    fn discard_lane(&mut self, key: OrderedLaneKey) -> bool {
        let Some(lane) = self.lanes.get_mut(&key) else {
            return false;
        };
        let changed = !lane.events.is_empty() || !lane.running;
        self.pending -= lane.events.len();
        lane.events.clear();
        if !lane.running {
            self.lanes.remove(&key);
        }
        changed
    }

    fn compact_ready(&mut self) {
        self.ready.retain(|key| self.lanes.contains_key(key));
    }

    fn pending(&self) -> usize {
        self.pending
    }

    fn contains(&self, key: OrderedLaneKey) -> bool {
        self.lanes.contains_key(&key)
    }
}

/// One owner for both ordered classes. Regular events share ordinary worker
/// capacity, while authentication can progress independently under saturation.
struct OrderedDispatcher {
    handlers: tokio::task::JoinSet<()>,
    task_keys: HashMap<tokio::task::Id, OrderedLaneKey>,
    sessions: HashMap<(PeerId, u8), (PeerSession, u64)>,
    next_generation: u64,
    ordered: OrderedHandlerQueue,
    critical: OrderedHandlerQueue,
    workers: Arc<Semaphore>,
    critical_workers: Arc<Semaphore>,
}

impl OrderedDispatcher {
    fn new(worker_limit: usize) -> Self {
        Self {
            handlers: tokio::task::JoinSet::new(),
            task_keys: HashMap::new(),
            sessions: HashMap::new(),
            next_generation: 1,
            ordered: OrderedHandlerQueue::default(),
            critical: OrderedHandlerQueue::default(),
            workers: Arc::new(Semaphore::new(worker_limit)),
            critical_workers: Arc::new(Semaphore::new(CRITICAL_WORKERS)),
        }
    }

    fn capacity(&self) -> IngressAvailability {
        IngressAvailability {
            regular: self.workers.available_permits() > 0,
            ordered: self.ordered.pending() < MAX_PENDING_ORDERED_EVENTS,
            critical: self.critical.pending() < MAX_CRITICAL_ORDERED_EVENTS,
        }
    }

    fn is_empty(&self) -> bool {
        self.handlers.is_empty() && self.ordered.pending() == 0 && self.critical.pending() == 0
    }

    fn queue(&mut self, channel: u8) -> &mut OrderedHandlerQueue {
        if channel == channels::AUTH_IDENTITY {
            &mut self.critical
        } else {
            &mut self.ordered
        }
    }

    fn lane_key(&mut self, base: (PeerId, u8), session: &PeerSession) -> OrderedLaneKey {
        if let Some((old_session, generation)) = self.sessions.get(&base) {
            let old_key = (base.0, base.1, *generation);
            if old_session.same_connection(session) {
                return old_key;
            }
            // Drop the old followers before overwriting the last session entry.
            // A running head keeps its key until its JoinSet result is collected.
            let queue = self.queue(base.1);
            if queue.discard_lane(old_key) {
                queue.compact_ready();
            }
        }
        let generation = self.next_generation;
        self.next_generation = generation.wrapping_add(1).max(1);
        self.sessions.insert(base, (session.clone(), generation));
        (base.0, base.1, generation)
    }

    fn complete(&mut self, result: Result<(tokio::task::Id, ()), tokio::task::JoinError>) {
        let id = match result {
            Ok((id, ())) => id,
            Err(err) => {
                warn!("event handler failed to join: {err}");
                err.id()
            }
        };
        let Some(key) = self.task_keys.remove(&id) else {
            return; // Unordered handler.
        };
        let queue = self.queue(key.1);
        queue.complete(key);
        // A retired head cannot remove a replacement with the same peer ID.
        if !queue.contains(key)
            && self
                .sessions
                .get(&(key.0, key.1))
                .is_some_and(|(_, generation)| *generation == key.2)
        {
            self.sessions.remove(&(key.0, key.1));
        }
    }

    fn prune(&mut self, transport: &TransportHandle) {
        let mut changed = false;
        self.sessions.retain(|base, (session, generation)| {
            let key = (base.0, base.1, *generation);
            if !transport.is_current_session(session) {
                changed |= self.ordered.discard_lane(key);
                changed |= self.critical.discard_lane(key);
            }
            self.ordered.contains(key) || self.critical.contains(key)
        });
        if changed {
            // Compact once per pass to bound stale keys while workers are blocked.
            self.ordered.compact_ready();
            self.critical.compact_ready();
        }
    }

    fn discard_session(&mut self, session: &PeerSession) {
        for queue in [&mut self.ordered, &mut self.critical] {
            queue.discard_matching(|event| {
                matches!(&event.event, ServerEvent::Message { session: queued, .. }
                    if queued.same_connection(session))
            });
        }
        self.sessions
            .retain(|_, (queued, _)| !queued.same_connection(session));
    }

    fn spawn_ready<Fut>(&mut self, mut task: impl FnMut(OrderedEvent, OwnedSemaphorePermit) -> Fut)
    where
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        for (queue, workers) in [
            (&mut self.ordered, &self.workers),
            (&mut self.critical, &self.critical_workers),
        ] {
            if !queue.ready.is_empty() {
                spawn_ready_ordered_with(
                    queue,
                    &mut self.handlers,
                    &mut self.task_keys,
                    workers.clone(),
                    &mut task,
                );
            }
        }
    }
}

// Waiting lane followers stay as event data; only runnable heads become tasks.
fn spawn_ready_ordered_with<E, F, Fut>(
    queue: &mut OrderedHandlerQueue<E>,
    handlers: &mut tokio::task::JoinSet<()>,
    task_keys: &mut HashMap<tokio::task::Id, OrderedLaneKey>,
    workers: Arc<Semaphore>,
    mut handle: F,
) where
    E: Send + 'static,
    F: FnMut(E, OwnedSemaphorePermit) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    while !queue.ready.is_empty() {
        let Ok(permit) = workers.clone().try_acquire_owned() else {
            break;
        };
        let Some((key, event)) = queue.start_next() else {
            drop(permit);
            break;
        };
        let id = handlers.spawn(handle(event, permit)).id();
        task_keys.insert(id, key);
    }
}

pub(super) fn is_high_frequency_inline_event(event: &ServerEvent) -> bool {
    matches!(event, ServerEvent::Message { channel, .. }
        if channels::PLAYER_AVATAR_QUALITY_CHANNELS.contains(channel))
}

pub(super) async fn handle_event(state: &ServerState, event: ServerEvent) -> Result<()> {
    match event {
        ServerEvent::ConnectionRequest(request) => {
            let remote_addr = request.remote_addr;
            let payload = request.payload.clone();
            session_lifecycle::handle_connection_request(state, remote_addr, payload, request).await
        }
        ServerEvent::PeerDisconnected {
            peer,
            session,
            reason,
        } => {
            if peer != session.peer_id() || !state.transport.close_session_admission(&session) {
                return Ok(());
            }
            session.wait_for_read_leases().await;
            session_lifecycle::handle_disconnect(state, &session, reason).await;
            Ok(())
        }
        ServerEvent::Message {
            peer,
            session,
            channel,
            delivery,
            payload,
        } => {
            if peer != session.peer_id() {
                return Ok(());
            }
            let Some(_lease) = session.try_read_lease() else {
                return Ok(());
            };
            if !state.transport.is_current_session(&session) {
                return Ok(());
            }
            handle_message(state, peer, Some(&session), channel, delivery, payload).await
        }
        ServerEvent::UnconnectedRequest {
            remote_addr, nonce, ..
        } => {
            let config = state.config.read().clone();
            let response = ServerInfoResponse {
                name: config.server_name,
                motd: config.server_motd,
                online: state.player_count() as u16,
                max: config.peer_limit.clamp(0, u16::MAX as i32) as u16,
                nonce,
            };
            state
                .transport
                .send_server_info(remote_addr, &response)
                .await?;
            Ok(())
        }
        ServerEvent::NatIntroductionRequest {
            remote_addr,
            local_addr,
            token,
        } => {
            if state.config.read().nat_punch_enabled {
                state
                    .p2p_broker
                    .handle_nat_introduction_request(
                        &state.transport,
                        local_addr,
                        remote_addr,
                        token,
                    )
                    .await;
            }
            Ok(())
        }
        ServerEvent::NetworkError(err) => {
            warn!("network error: {err}");
            Ok(())
        }
        ServerEvent::PeerConnected(_) => Ok(()),
    }
}
