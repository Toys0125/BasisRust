//! Server scenarios that need private state, handler injection or explicit
//! scheduling. Public UDP contracts live in tests/wire.
mod admission;
mod departures;
mod dispatcher;
mod lifecycle;
mod realtime;
mod rest_api;

use crate::{
    test_support::{Client, LOOPBACK},
    ServerState,
};
use basis_protocol::{
    channels,
    io::NetWriter,
    messages::{BasisMessageSubscribe, BasisSerialize},
};
use basis_transport::{
    DeliveryMethod, OrderedAdmissionConfig, OrderedEvent, PeerId, PeerSession, ServerEvent,
    TransportHandle,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::sync::mpsc;

fn registry_subscription(id: u16) -> Bytes {
    let mut payload = NetWriter::new();
    payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![id] }
        .serialize(&mut payload)
        .unwrap();
    Bytes::from(payload.into_vec())
}

fn registry_subscribe_event(peer: PeerId, session: PeerSession) -> ServerEvent {
    ServerEvent::Message {
        peer,
        session,
        channel: channels::REGISTRY_CONTROL,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: registry_subscription(42),
    }
}

async fn wait_for_disconnect_cleanups(state: &ServerState) {
    let tasks = std::mem::take(&mut *state.disconnect_tasks.lock());
    for task in tasks {
        task.await.unwrap();
    }
}

async fn receive_leave_for(client: &mut Client, peer: PeerId) {
    client
        .receive(|channel, payload| {
            channel == channels::DISCONNECTION
                && payload
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .any(|bytes| u16::from_le_bytes(*bytes) == peer)
        })
        .await;
}

async fn wait_for_peer_id_recycle(state: &ServerState, peer: PeerId) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.retiring_peer_ids.contains_key(&peer) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("peer ID retirement marker must drain");
}

async fn stop_leave_worker(state: &ServerState) {
    let worker = state
        .workers
        .lock()
        .leave_broadcast
        .take()
        .expect("running leave broadcaster");
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
}

// Saturation tests must occupy every ordinary handler before injecting events.
fn ordinary_worker_limit() -> usize {
    std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32)
}

/// Real transport queues whose dispatcher is controlled by the test.
struct OrderedIngress {
    events: mpsc::Receiver<ServerEvent>,
    ordered: mpsc::Receiver<OrderedEvent>,
    critical: mpsc::Receiver<OrderedEvent>,
}

impl OrderedIngress {
    async fn install(state: &mut ServerState) -> Self {
        Self::with_limits(
            state,
            OrderedAdmissionConfig {
                regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
                critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
                per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
                per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
                critical_per_lane: 2,
                critical_per_peer: 2,
                critical_channel: channels::AUTH_IDENTITY,
            },
        )
        .await
    }

    async fn with_limits(state: &mut ServerState, limits: OrderedAdmissionConfig) -> Self {
        let (transport, events) =
            TransportHandle::bind_with_statistics_options(LOOPBACK, true, true)
                .await
                .unwrap();
        let (ordered, critical) = transport.enable_ordered_admission(limits).unwrap();

        // Startup gave the broadcaster a clone of the original transport. It
        // must fence and recycle IDs on the same transport as the test peers.
        stop_leave_worker(state).await;
        state.transport.shutdown();
        state.transport = transport;
        let worker = crate::departures::spawn_leave_broadcast_loop(state.clone());
        state.workers.lock().leave_broadcast = Some(worker);
        Self {
            events,
            ordered,
            critical,
        }
    }
}
