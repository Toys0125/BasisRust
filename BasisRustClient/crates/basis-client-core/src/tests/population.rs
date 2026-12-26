use super::test_client;
use crate::population::{publish_client_batch, replace_client_if_current};
use crate::receiver::{ping_bucket_matches, shared_maintenance_loop};
use crate::shutdown::Shutdown;
use crate::transport::{MaintenanceOptions, PING_INTERVAL_TICKS};
use basis_transport::{PacketProperty, DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};
use tokio::time;

#[test]
fn shared_ping_buckets_visit_each_population_once_per_interval() {
    for population in [1, 14, 15, 1000] {
        let mut visits = vec![0usize; population];
        let mut bucket_total = 0;
        for tick in 0..PING_INTERVAL_TICKS {
            let bucket_count = (0..population)
                .filter(|slot| ping_bucket_matches(*slot, tick))
                .count();
            assert!(bucket_count <= population.div_ceil(PING_INTERVAL_TICKS));
            bucket_total += bucket_count;
            for (slot, visits) in visits.iter_mut().enumerate() {
                if ping_bucket_matches(slot, tick) {
                    *visits += 1;
                }
            }
        }
        assert_eq!(bucket_total, population);
        assert!(visits.iter().all(|visits| *visits == 1));
    }
}

#[tokio::test]
async fn shared_maintenance_loop_actually_flushes_pending_acks() {
    // Regression test for a batching change that passed every unit test while being entirely
    // dead: the flush was added to the per-client `maintenance_loop`, but shared maintenance
    // defaults on, so that loop never spawns and nothing was ever sent. The symptom was a
    // server that queued 32M reliable messages with 915 peers attached and `acks_in=37`.
    //
    // This drives the loop that actually runs, so a flush added to the wrong one fails here.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.in_use.store(true, Ordering::Relaxed);

    // A received reliable packet arms its channel, exactly as `handle_channeled` does.
    assert!(client
        .transport
        .received_reliable
        .lock()
        .expect("receive state mutex poisoned")
        .mark_new(9, 0));
    client.transport.ack_pending.store(true, Ordering::Relaxed);

    let clients = Arc::new(Mutex::new(vec![Arc::clone(&client)]));
    let refresh = Arc::new(Notify::new());
    let shutdown = Shutdown::new();
    let task = tokio::spawn({
        let clients = Arc::clone(&clients);
        let refresh = Arc::clone(&refresh);
        let shutdown = shutdown.clone();
        async move { shared_maintenance_loop(clients, refresh, shutdown).await }
    });

    let mut buffer = [0u8; 2048];
    let len = time::timeout(Duration::from_secs(2), server.recv(&mut buffer))
        .await
        .expect("shared maintenance must flush the armed ACK")
        .unwrap();
    assert_eq!(
        buffer[0] & 0x1f,
        PacketProperty::Ack as u8,
        "an ACK, not something else"
    );
    assert_eq!(
        len,
        LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2,
        "a full LiteNetLib ACK window: 4-byte header plus 17 bytes of bits"
    );
    assert_eq!(buffer[3], 9, "the armed channel's id");
    assert_eq!(
        u16::from_le_bytes([buffer[1], buffer[2]]),
        0,
        "window start"
    );
    assert_eq!(
        buffer[4] & 1,
        1,
        "sequence 0 acknowledged at its absolute bit"
    );

    // The flag is cleared, so an unchanged window is not re-sent. That is the whole point of
    // batching: one datagram per change, not one per tick.
    assert!(
        time::timeout(Duration::from_millis(120), server.recv(&mut buffer))
            .await
            .is_err(),
        "an unchanged ACK window must not be re-sent"
    );

    shutdown.request();
    refresh.notify_one();
    let _ = time::timeout(Duration::from_secs(1), task).await;
}

#[tokio::test]
async fn batch_publish_preserves_dense_indices_and_notifies_complete_snapshot() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let managed = Arc::new(Mutex::new(Vec::new()));
    let refresh = Arc::new(Notify::new());
    let maintenance = MaintenanceOptions {
        shared: true,
        refresh: refresh.clone(),
    };
    let scene_session = crate::scene::SceneSession::new(24, None, 1);
    let batch = vec![
        test_client(0, server_addr).await,
        test_client(1, server_addr).await,
        test_client(2, server_addr).await,
    ];
    let notified = refresh.notified();
    publish_client_batch(&managed, 0, &batch, &maintenance, Some(&scene_session))
        .await
        .unwrap();
    time::timeout(Duration::from_secs(1), notified)
        .await
        .unwrap();
    assert_eq!(scene_session.sender_capacity(), 3);
    let partial_addition = vec![test_client(3, server_addr).await];
    publish_client_batch(
        &managed,
        3,
        &partial_addition,
        &maintenance,
        Some(&scene_session),
    )
    .await
    .unwrap();
    assert_eq!(scene_session.sender_capacity(), 4);
    let snapshot = managed.lock().await;
    assert_eq!(
        snapshot
            .iter()
            .map(|client| client.index)
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
}

#[tokio::test]
async fn stale_reconnect_cannot_replace_or_notify() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let old = test_client(0, server_addr).await;
    let current = test_client(0, server_addr).await;
    let replacement = test_client(0, server_addr).await;
    let managed = Arc::new(Mutex::new(vec![current.clone()]));
    let refresh = Arc::new(Notify::new());
    let maintenance = MaintenanceOptions {
        shared: true,
        refresh: refresh.clone(),
    };
    let notified = refresh.notified();

    assert!(!replace_client_if_current(&managed, 0, &old, &replacement, &maintenance).await);
    assert!(time::timeout(Duration::from_millis(50), notified)
        .await
        .is_err());
    assert!(Arc::ptr_eq(&managed.lock().await[0], &current));
}

#[tokio::test]
async fn replacement_releases_the_old_blocked_receive_task() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let old = test_client(0, server_addr).await;
    let replacement = test_client(0, server_addr).await;
    let managed = Arc::new(Mutex::new(vec![old.clone()]));
    let maintenance = MaintenanceOptions {
        shared: false,
        refresh: Arc::new(Notify::new()),
    };
    let weak = Arc::downgrade(&old);
    let receiver = tokio::spawn(old.clone().receive_loop());
    tokio::task::yield_now().await;

    assert!(replace_client_if_current(&managed, 0, &old, &replacement, &maintenance).await);
    time::timeout(Duration::from_secs(1), receiver)
        .await
        .expect("old receive task remained blocked")
        .unwrap()
        .unwrap();
    assert!(!old.transport.in_use.load(Ordering::Relaxed));
    assert!(!old.transport.connected.load(Ordering::Relaxed));
    assert!(Arc::ptr_eq(&managed.lock().await[0], &replacement));

    drop(old);
    assert!(weak.upgrade().is_none());
}
