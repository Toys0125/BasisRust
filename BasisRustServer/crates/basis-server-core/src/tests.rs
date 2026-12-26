use super::*;
use crate::test_support::{loopback_config, start_test_server};

#[tokio::test]
async fn server_workers_share_a_single_reclaim_hook() {
    let (server, _events) = ServerState::manual_ingress(ServerConfig {
        use_auth: false,
        ..ServerConfig::default()
    })
    .await;
    let worker = server.clone();
    worker.poll_memory_reclaim();
    let calls = Arc::new(AtomicU64::new(0));
    let epoch = memory_reclaim::MemoryReclaimEpoch::new(Arc::new({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::Relaxed);
        }
    }));
    server.set_memory_reclaim_epoch(epoch.clone()).unwrap();
    assert!(worker
        .set_memory_reclaim_epoch(memory_reclaim::MemoryReclaimEpoch::new(Arc::new(
            || panic!("hook replaced")
        )))
        .is_err());
    epoch.request_reclaim();
    worker.poll_memory_reclaim();
    server.poll_memory_reclaim();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    std::thread::spawn(move || worker.poll_memory_reclaim())
        .join()
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    server.shutdown().await.unwrap();
}

#[test]
fn ownership_get_and_remove_authorize_authenticated_peer_not_payload_player() {
    let ownership = OwnershipState::default();
    let authenticated_peer = 17;
    let spoofed_player_id = 29;

    // GET creates ownership for the authenticated requester, even when the
    // serialized player_id names another peer.
    assert_eq!(
        ownership.request_new_or_existing("new-object", authenticated_peer),
        authenticated_peer
    );
    assert_eq!(
        ownership.request_new_or_existing("new-object", spoofed_player_id),
        authenticated_peer
    );

    ownership.switch_ownership("owned-object", authenticated_peer);
    // A forged REMOVE cannot delete another peer's ownership.
    assert!(!ownership.remove_if_owner("owned-object", spoofed_player_id));
    let retained = ownership
        .all()
        .into_iter()
        .map(|owner| owner.ownership_id)
        .collect::<Vec<_>>();
    assert!(retained.iter().any(|id| id == "new-object"));
    assert!(retained.iter().any(|id| id == "owned-object"));
    // Legitimate owner removal still works.
    assert!(ownership.remove_if_owner("owned-object", authenticated_peer));
    assert!(!ownership.remove_if_owner("owned-object", authenticated_peer));
}

#[tokio::test]
async fn configured_storage_initialization_failure_stops_server_startup() {
    let mut registry = StorageBackendRegistry::new();
    registry
        .register("unavailable", |_| async {
            anyhow::bail!("database is intentionally offline")
        })
        .unwrap();
    let config = ServerConfig {
        password: "storage-startup-test-password".into(),
        storage_enabled: true,
        storage_backend: "unavailable".into(),
        has_file_support: false,
        set_port: 0,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        ..ServerConfig::default()
    };
    let base_dir = std::env::temp_dir();
    let error = ServerState::start_with_storage_registry(config, &base_dir, registry)
        .await
        .err()
        .expect("storage initialization failures must stop startup");
    assert!(format!("{error:#}").contains("database is intentionally offline"));
}

#[tokio::test(start_paused = true)]
async fn shutdown_wakes_pending_and_late_subscribers_without_advancing_time() {
    let (sender, receiver) = watch::channel(false);
    let mut waiting = ShutdownSignal(receiver);
    let task = tokio::spawn(async move {
        waiting
            .wait_for_timer(tokio::time::sleep(DATABASE_SNAPSHOT_INTERVAL))
            .await
    });
    tokio::task::yield_now().await;
    let now = tokio::time::Instant::now();
    sender.send_replace(true);
    assert!(!task.await.unwrap());
    let mut late = ShutdownSignal(sender.subscribe());
    assert!(!late.wait_for_timer(std::future::ready(())).await);
    assert_eq!(tokio::time::Instant::now(), now);
}

#[tokio::test(start_paused = true)]
async fn periodic_database_snapshot_worker_persists_dirty_state_and_stops() {
    let path = std::env::temp_dir().join(format!("basis-periodic-{}.json", uuid::Uuid::new_v4()));
    let database = PersistentDatabase::file_backed(&path);
    database.add_or_update(basis_server_storage::BasisData {
        name: "periodic".into(),
        json_payload: serde_json::json!(1),
    });
    let (shutdown, receiver) = watch::channel(false);
    let worker = spawn_database_snapshot_loop(database.clone(), ShutdownSignal(receiver));
    tokio::task::yield_now().await;
    tokio::time::advance(DATABASE_SNAPSHOT_INTERVAL - Duration::from_millis(1)).await;
    assert!(
        !path.exists(),
        "dirty updates must wait for the snapshot interval"
    );
    database.add_or_update(basis_server_storage::BasisData {
        name: "periodic".into(),
        json_payload: serde_json::json!(2),
    });
    tokio::time::advance(Duration::from_millis(1)).await;
    // The save uses a real blocking filesystem task. Resume time so a broken
    // worker fails the timeout rather than depending on paused-clock scheduling.
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the periodic worker must save without a shutdown call");
    let restored = PersistentDatabase::file_backed(&path);
    restored.load().unwrap();
    assert_eq!(
        restored.get("periodic").unwrap().json_payload,
        serde_json::json!(2)
    );
    shutdown.send_replace(true);
    tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .expect("the snapshot worker must stop promptly")
        .unwrap();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn shutdown_saves_before_worker_wait_and_again_after_final_updates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory
        .path()
        .join(ServerConfig::CONFIG_FOLDER_NAME)
        .join("database.json");
    let config = ServerConfig {
        has_file_support: true,
        use_auth: false,
        set_port: 0,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        ..ServerConfig::default()
    };
    let (server, _shutdown_tx) = ServerState::start(config, directory.path()).await.unwrap();
    server
        .database
        .add_or_update(basis_server_storage::BasisData {
            name: "initial".into(),
            json_payload: serde_json::json!(1),
        });
    let (ready_tx, ready_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let database = server.database.clone();
    server
        .workers
        .lock()
        .background
        .push(tokio::spawn(async move {
            ready_tx.send(()).unwrap();
            release_rx.await.unwrap();
            database.add_or_update(basis_server_storage::BasisData {
                name: "final".into(),
                json_payload: serde_json::json!(2),
            });
        }));
    ready_rx.await.unwrap();
    let mut shutdown = Box::pin(server.shutdown());
    // Poll shutdown until it is waiting on the deliberately blocked worker.
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut shutdown)
            .await
            .is_err()
    );
    let saved = PersistentDatabase::file_backed(&path);
    saved.load().unwrap();
    assert!(saved.get("initial").is_some());
    assert!(saved.get("final").is_none());
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap()
        .unwrap();
    saved.load().unwrap();
    assert!(saved.get("final").is_some());
    assert!(server.workers.lock().leave_broadcast.is_none());
    assert!(server.workers.lock().background.is_empty());
    assert!(server.tick_thread.lock().is_none());
    assert!(Arc::ptr_eq(&server.0, &server.clone().0));
}

#[tokio::test]
async fn shared_startup_rejects_empty_password_before_files_or_socket() {
    let path = std::env::temp_dir().join(format!("basis-invalid-auth-{}", uuid::Uuid::new_v4()));
    // Occupying the port proves auth validation happens before socket bind.
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for password in ["", " \t"] {
        let config = ServerConfig {
            password: password.into(),
            use_auth: true,
            has_file_support: true,
            set_port: socket.local_addr().unwrap().port(),
            ..loopback_config()
        };
        let error = ServerState::start(config, &path)
            .await
            .err()
            .expect("invalid auth must fail");
        assert!(
            error.to_string().contains("authentication is enabled"),
            "{error:#}"
        );
        assert!(
            !path.exists(),
            "invalid auth must not create configuration files"
        );
    }
}

#[tokio::test]
async fn shared_startup_leaves_api_disabled_when_key_is_empty() {
    let path = std::env::temp_dir().join(format!("basis-empty-api-key-{}", uuid::Uuid::new_v4()));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ServerConfig {
        api_enabled: true,
        api_host: "127.0.0.1".into(),
        api_port: socket.local_addr().unwrap().port(),
        ..loopback_config()
    };

    let (server, _shutdown_tx) = ServerState::start(config, &path)
        .await
        .expect("an empty API key disables the listener");
    server.shutdown().await.unwrap();
    assert!(!path.exists());
}

#[tokio::test]
async fn verbose_status_reports_avatar_pacing_only_with_extended_metrics() {
    let (server, _shutdown_tx, _) = start_test_server(ServerConfig {
        health_include_extended_metrics: true,
        ..loopback_config()
    })
    .await;
    let status = server.status_text_with_detail(true);
    assert!(status.contains("tick_period_ms=4"));
    assert!(status.contains("pending_replacements=0 pending_buffered=0"));
    assert!(status.contains("Avatar workers: send="));
    assert!(status.contains("budget_percent=60"));
    {
        let mut settings = server.config.write();
        settings.bsrmax_degree_of_parallelism = 1;
        settings.bsrsend_phase_budget_percent = 75;
    }
    server.refresh_runtime_config();
    let pinned = server.status_text_with_detail(true);
    assert!(pinned.contains("Avatar workers: send=1/1"));
    assert!(pinned.contains("budget_percent=75"));
    server.config.write().health_include_extended_metrics = false;
    assert!(!server
        .status_text_with_detail(true)
        .contains("tick_period_ms="));
    server.shutdown().await.unwrap();
}
