//! Queue setup and lifecycle fences for tests that control ingress directly.
use crate::{
    test_support::{loopback_config, Client},
    ServerState,
};
use basis_protocol::{
    channels,
    io::NetWriter,
    messages::{BasisMessageSubscribe, BasisSerialize},
};
use basis_transport::{
    DeliveryMethod, OrderedAdmissionConfig, OrderedEvent, PeerId, PeerSession, ServerEvent,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) fn registry_subscription(id: u16) -> Bytes {
    let mut payload = NetWriter::new();
    payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![id] }
        .serialize(&mut payload)
        .unwrap();
    Bytes::from(payload.into_vec())
}

pub(crate) fn registry_subscribe_event(peer: PeerId, session: PeerSession) -> ServerEvent {
    ServerEvent::Message {
        peer,
        session,
        channel: channels::REGISTRY_CONTROL,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: registry_subscription(42),
    }
}

pub(crate) async fn wait_for_disconnect_cleanups(state: &ServerState) {
    let tasks = std::mem::take(&mut *state.disconnect_tasks.lock());
    for task in tasks {
        task.await.unwrap();
    }
}

pub(crate) async fn receive_leave_for(client: &mut Client, peer: PeerId) {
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

pub(crate) async fn wait_for_peer_id_recycle(state: &ServerState, peer: PeerId) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.retiring_peer_ids.contains_key(&peer) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("peer ID retirement marker must drain");
}

pub(crate) async fn stop_leave_worker(state: &ServerState) {
    let worker = state
        .workers
        .lock()
        .leave_broadcast
        .take()
        .expect("running leave broadcaster");
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
}

/// Real transport queues whose dispatcher is controlled by the test.
pub(crate) struct OrderedIngress {
    pub(crate) events: mpsc::Receiver<ServerEvent>,
    pub(crate) ordered: mpsc::Receiver<OrderedEvent>,
    pub(crate) critical: mpsc::Receiver<OrderedEvent>,
}

impl OrderedIngress {
    pub(crate) async fn start() -> (ServerState, Self) {
        Self::with_limits(OrderedAdmissionConfig {
            regular_capacity: crate::dispatcher::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::dispatcher::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::dispatcher::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::dispatcher::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .await
    }

    pub(crate) async fn with_limits(limits: OrderedAdmissionConfig) -> (ServerState, Self) {
        let (state, events) = ServerState::manual_ingress(crate::ServerConfig {
            use_auth_identity: false,
            ..loopback_config()
        })
        .await;
        let (ordered, critical) = state.transport.enable_ordered_admission(limits).unwrap();
        let worker = crate::departures::spawn_leave_broadcast_loop(state.clone());
        state.workers.lock().leave_broadcast = Some(worker);
        (
            state,
            Self {
                events,
                ordered,
                critical,
            },
        )
    }
}
