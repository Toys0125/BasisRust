//! Server scenarios that need private state, handler injection or explicit
//! scheduling. Public UDP contracts live in tests/wire.
mod admission;
mod departures;
mod dispatcher;
mod lifecycle;
mod realtime;
mod rest_api;

use crate::{test_support::Client, ServerState};
use basis_protocol::{
    channels,
    io::NetWriter,
    messages::{BasisMessageSubscribe, BasisSerialize},
};
use basis_transport::{DeliveryMethod, PeerId, PeerSession, ServerEvent};
use bytes::Bytes;
use std::time::Duration;

fn registry_subscribe_event(peer: PeerId, session: PeerSession) -> ServerEvent {
    let mut payload = NetWriter::new();
    payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![42] }
        .serialize(&mut payload)
        .unwrap();
    ServerEvent::Message {
        peer,
        session,
        channel: channels::REGISTRY_CONTROL,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::from(payload.as_slice().to_vec()),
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

async fn replace_leave_worker(state: &ServerState) {
    stop_leave_worker(state).await;
    let worker = crate::departures::spawn_leave_broadcast_loop(state.clone());
    state.workers.lock().leave_broadcast = Some(worker);
}
