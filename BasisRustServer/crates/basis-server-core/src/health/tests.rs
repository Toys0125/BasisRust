use super::*;
use basis_protocol::config::ServerConfig;
use serde_json::{json, Value};
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn timing_and_bsr_share_flat_worker_fields_and_keep_their_own_units() {
    let avatar = AvatarSyncStats {
        send: SendWorkerStats {
            workers: 3,
            cap: 8,
            budget_percent: 62,
            duty: 0.25,
            pairs_per_worker_ms: 12.5,
            cpu_fraction: 0.5,
            cores: 16,
        },
        tick_count: 4,
        tick_period_ms: 20,
        build_micros: 51,
        flush_micros: 33,
        smoothed_tick_micros: 1250,
        receiver_cycle_micros: 5500,
        ..AvatarSyncStats::default()
    };
    let timing = json!(AvatarTimingMetrics::from(&avatar));
    let load = json!(BsrLoadMetrics::from(&avatar));
    for block in [&timing, &load] {
        assert_eq!(block["sendWorkers"], 3);
        assert_eq!(block["sendWorkerCap"], 8);
        assert_eq!(block["sendBudgetPercent"], 62);
        assert_eq!(block["sendDuty"], 0.25);
        assert_eq!(block["pairsPerWorkerMs"], 12.5);
        assert!(block.get("send").is_none());
    }
    assert_eq!(timing["avgBuildUs"], 12);
    assert_eq!(timing["avgFlushUs"], 8);
    assert_eq!(timing["smoothTickUs"], 1250);
    assert_eq!(timing["receiverCycleMs"], 5);
    assert_eq!(timing["availableCores"], 16);
    assert_eq!(timing["processCpuFraction"], 0.5);
    assert!(load.get("processCpuFraction").is_none());
    assert!(load.get("availableCores").is_none());
    assert_eq!(load["tickMs"], 1.25);
    assert_eq!(load["hz"], 50);
    assert_eq!(load["intervalMs"], 20);

    let empty = AvatarSyncStats::default();
    let timing = AvatarTimingMetrics::from(&empty);
    assert_eq!((timing.avg_build_us, timing.avg_flush_us), (0, 0));
    assert_eq!(BsrLoadMetrics::from(&empty).interval_ms, 1);
}

#[test]
fn profiler_window_preserves_per_tick_times_and_distinct_codec_totals() {
    let snapshot = BsrProfilerSnapshot {
        captured_at: UNIX_EPOCH,
        ticks: 2,
        messages: 6,
        sends: 5,
        pre_serializations: 7,
        pre_serializations_skipped: 2,
        drain_micros: 100,
        process_micros: 200,
        distance_micros: 300,
        update_micros: 400,
        trigger_micros: 1000,
        bundles_emitted: 4,
        bundle_messages: 10,
        bundle_tail_uncompressed: 0,
        bundle_fallbacks: 1,
        bundle_retries: 2,
        bundle_raw_bytes: 1200,
        bundle_compressed_bytes: 500,
        bundle_deflate_micros: 500,
        bundle_zstd_emitted: 1,
        bundle_zstd_raw_bytes: 400,
        bundle_zstd_compressed_bytes: 100,
        bundle_zstd_micros: 200,
    };
    let window = json!(bsr_window_metrics(snapshot));
    assert_eq!(window["capturedTime"], "1970-01-01T00:00:00Z");
    assert_eq!(window["msPerTick"]["total"], 1.0);
    assert_eq!(window["preSerializedSkipped"], 2);
    let bundles = &window["bundles"];
    assert_eq!(bundles["avgMessages"], 2.5);
    assert_eq!(bundles["savedBytes"], 700);
    assert_eq!(bundles["avgDeflateUs"], 125.0);
    assert_eq!(
        bundles["zstd"]["dictGeneration"],
        AVATAR_BUNDLE_DICTIONARY_GENERATION
    );
    assert_eq!(bundles["zstd"]["shareOfBundles"], 0.25);
    assert_eq!(bundles["zstd"]["ratio"], 0.25);
    assert_eq!(bundles["zstd"]["lz4Ratio"], 0.5);
    assert_eq!(bundles["zstd"]["lz4AvgUs"], 100.0);
}

async fn fetch_health(addr: SocketAddr) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
        serde_json::from_str(body).unwrap()
    })
    .await
    .expect("health endpoint timed out")
}

#[tokio::test]
async fn server_health_follows_live_flags_and_preserves_response_shape() {
    let config = ServerConfig {
        has_file_support: false,
        use_auth: false,
        set_port: 0,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        health_check_host: "127.0.0.1".into(),
        health_check_port: 0,
        health_include_extended_metrics: true,
        health_include_bsr_profiling: true,
        ..ServerConfig::default()
    };
    let (server, shutdown) = ServerState::start(config, &std::env::temp_dir())
        .await
        .unwrap();
    let addr = server.start_health_server().await.unwrap();
    let enabled = fetch_health(addr).await;
    {
        let mut config = server.config.write();
        config.enable_statistics = false;
        config.health_include_extended_metrics = false;
        config.health_include_bsr_profiling = false;
    }
    let disabled = fetch_health(addr).await;
    let _ = shutdown.send(());
    server.shutdown().await.unwrap();

    assert_eq!(enabled["status"], "healthy");
    assert_eq!(enabled["players_online"], 0);
    assert_eq!(enabled["statisticsCapabilities"]["enabled"], true);
    assert_eq!(enabled["transport"]["peers"], 0);
    assert_eq!(
        enabled["droppedUnreliable"],
        enabled["transport"]["udpSendWouldBlock"]
    );
    assert!(enabled["extended"]["avatarSync"]["gpuDistance"].is_object());
    assert!(enabled["extended"]["avatarTiming"]["sendWorkerCap"].is_u64());
    assert!(enabled["bsr"]["load"]["sendWorkerCap"].is_u64());
    assert!(enabled["bsr"].get("window").is_some());
    assert_eq!(enabled["extended"]["images"]["cacheBytes"], 0);
    assert_eq!(
        enabled["extended"].get("uploadBudget").is_some(),
        cfg!(feature = "benchmark-validation")
    );
    assert_eq!(disabled["statisticsCapabilities"]["enabled"], false);
    for name in ["transport", "sent", "bsr", "extended"] {
        assert!(disabled.get(name).is_none(), "{name}");
    }
}
