use super::test_client_with_voice_diagnostics;
use crate::shutdown::Shutdown;
#[cfg(unix)]
use crate::voice::VoiceLibrary;
use crate::voice::{
    choose_next_speaker, distance_within, opus_packet_duration_ms, serialize_audio_segment,
    serialize_voice_exclusions, voice_speaker_target, OggOpusPackets,
};
use basis_protocol::channels;
use basis_transport::{DeliveryMethod, PacketProperty};
use std::collections::HashSet;
#[cfg(unix)]
use std::io::Write;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::net::UdpSocket;
#[cfg(unix)]
use tokio::sync::Notify;
use tokio::time;
#[cfg(unix)]
use uuid::Uuid;

#[tokio::test]
async fn shutdown_cancels_pending_voice_phase_without_sending_a_packet() {
    use crate::simulation::CadenceOptions;
    use crate::voice::{voice_playback_task, OpusPacket, VoiceClip, VoicePlaybackContext};
    use tokio::sync::{mpsc, Mutex};

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = super::test_client(1, server.local_addr().unwrap()).await;
    let shutdown = Shutdown::new();
    let (done_tx, mut done) = mpsc::unbounded_channel();
    let context = VoicePlaybackContext {
        clients: Arc::new(Mutex::new(vec![client.clone()])),
        hearing_distance: 25.0,
        frame_duration: Duration::from_secs(60),
        shutdown: shutdown.clone(),
        done_tx,
        cadence: CadenceOptions::from(&crate::ClientOptions::default()),
    };
    let clip = VoiceClip {
        path: "test.opus".into(),
        packets: Arc::new(OggOpusPackets {
            packets: vec![OpusPacket {
                data: vec![0xf8, 0xff, 0xfe],
                duration_ms: 20,
            }],
        }),
    };
    let playback = voice_playback_task(client.clone(), clip, context);
    tokio::pin!(playback);
    tokio::select! {
        biased;
        _ = &mut playback => panic!("expected a pending initial phase"),
        _ = std::future::ready(()) => {}
    }
    shutdown.request();
    time::timeout(Duration::from_millis(500), playback)
        .await
        .expect("shutdown must interrupt the pending initial phase");
    assert_eq!(done.try_recv().unwrap(), client.index);
    assert_eq!(client.transport.voice_sequence.load(Ordering::Relaxed), 0);
    assert!(client.transport.pending_reliable.lock().await.is_empty());
}

#[tokio::test]
async fn reliable_voice_diagnostics_skip_duplicates_on_direct_merged_and_compact_merged() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client_with_voice_diagnostics(0, server_addr, true).await;

    let cases = [
        (DeliveryMethod::ReliableOrdered, 20u16, 1u8),
        (DeliveryMethod::ReliableUnordered, 21u16, 2u8),
        (DeliveryMethod::ReliableOrdered, 22u16, 3u8),
    ];
    for (index, (delivery, transport_sequence, voice_sequence)) in cases.into_iter().enumerate() {
        let channel_id = DeliveryMethod::channel_id(channels::VOICE, delivery);
        let payload = [7, voice_sequence, 0, 0xf8, 0];
        let mut raw = vec![PacketProperty::Channeled as u8];
        raw.extend_from_slice(&transport_sequence.to_le_bytes());
        raw.push(channel_id);
        raw.extend_from_slice(&payload);

        let ingress = match index {
            0 => raw.clone(),
            1 => {
                let mut merged = vec![PacketProperty::Merged as u8];
                merged.extend_from_slice(&(raw.len() as u16).to_le_bytes());
                merged.extend_from_slice(&raw);
                merged
            }
            _ => {
                let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, raw.len() as u8];
                compact.extend_from_slice(&raw);
                compact
            }
        };

        client.handle_packet(&ingress).await.unwrap();
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (index as u64 + 1, 0),
            "new reliable packet should be counted once"
        );

        // Simulate the ACK flush taking the current dirty channel, then replay
        // the exact raw packet. Duplicate rejection must still schedule an ACK.
        client
            .reliable_receive_state()
            .unwrap()
            .take_dirty_channels();
        client.transport.ack_pending.store(false, Ordering::Relaxed);
        client.handle_packet(&ingress).await.unwrap();
        assert!(client.transport.ack_pending.load(Ordering::Relaxed));
        assert_eq!(
            client
                .reliable_receive_state()
                .unwrap()
                .take_dirty_channels(),
            vec![channel_id]
        );
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (index as u64 + 1, 0),
            "transport retransmission should not be counted as another voice receive"
        );
    }
}

#[tokio::test]
async fn unreliable_voice_repeats_remain_counted() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = test_client_with_voice_diagnostics(0, server_addr, true).await;
    let packet = [
        PacketProperty::Unreliable as u8,
        channels::VOICE,
        7,
        4,
        0,
        0xf8,
        0,
    ];

    client.handle_packet(&packet).await.unwrap();
    client.handle_packet(&packet).await.unwrap();

    assert_eq!(
        client
            .hooks
            .voice_diagnostics
            .as_ref()
            .unwrap()
            .receive_counts_for_test(7),
        (2, 1),
        "unreliable repeats have no transport deduplication and remain observable"
    );
}

#[test]
fn voice_exclusions_match_the_channel_and_count_width() {
    assert_eq!(
        serialize_voice_exclusions(&[7, 300]).unwrap(),
        (channels::AUDIO_RECIPIENTS_INVERTED, vec![2, 7, 0, 44, 1])
    );

    let ids: Vec<u16> = (1..=256).collect();
    let (channel, small) = serialize_voice_exclusions(&ids[..255]).unwrap();
    assert_eq!(channel, channels::AUDIO_RECIPIENTS_INVERTED);
    assert_eq!(small[0], 255);
    assert_eq!(small.len(), 1 + 255 * 2);

    let (channel, large) = serialize_voice_exclusions(&ids).unwrap();
    assert_eq!(channel, channels::AUDIO_RECIPIENTS_INVERTED_LARGE);
    assert_eq!(&large[..2], &[0, 1]);
    assert_eq!(&large[2..large.len() - 2], &small[1..]);
    assert_eq!(&large[large.len() - 2..], &[0, 1]);
}

#[test]
fn audio_segment_serialization_matches_unity_wire_header() {
    assert_eq!(
        serialize_audio_segment(9, &[0xaa, 0xbb, 0xcc]),
        vec![9, 0, 0xaa, 0xbb, 0xcc]
    );
}

#[test]
fn voice_distance_filter_includes_boundary() {
    assert!(distance_within([0.0, 0.0, 0.0], [25.0, 0.0, 0.0], 25.0));
    assert!(!distance_within([0.0, 0.0, 0.0], [25.01, 0.0, 0.0], 25.0));
}

#[test]
fn ogg_opus_parser_skips_headers_and_extracts_audio_packets() {
    let mut bytes = Vec::new();
    bytes.extend(build_ogg_page(&[
        b"OpusHead".as_slice(),
        b"OpusTags".as_slice(),
        b"abc".as_slice(),
    ]));
    let packets = OggOpusPackets::parse(&bytes).unwrap();
    assert_eq!(packets.packets[0].data, b"abc".to_vec());
}

#[cfg(unix)]
struct FakeVoiceEncoder {
    root: PathBuf,
    audio: PathBuf,
    executable: PathBuf,
    inputs: Vec<PathBuf>,
}

#[cfg(unix)]
impl FakeVoiceEncoder {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("basis-voice-test-{}", Uuid::new_v4()));
        let audio = root.join("audio");
        std::fs::create_dir_all(&audio).unwrap();
        let executable = root.join("ffmpeg");
        // Record each process and output for cancellation checks, and gate completion.
        std::fs::write(
            &executable,
            r#"#!/bin/sh
want_input=0
for argument do
    if [ "$want_input" = 1 ]; then input="$argument"; want_input=0; fi
    if [ "$argument" = '-i' ]; then want_input=1; fi
    output="$argument"
done
: > "$output"
printf '%s\n%s\n' "$$" "$output" > "$input.started"
printf 'out_time=00:00:01.000000\nspeed=1x\nprogress=continue\n'
while [ ! -f "$input.release" ]; do sleep 0.01; done
cat "$input" > "$output"
printf 'out_time=00:00:02.000000\nspeed=2x\nprogress=end\n'
"#,
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
        let inputs = (0..5)
            .map(|index| {
                let input = audio.join(format!("{index}.opus"));
                std::fs::write(&input, build_ogg_page(&[&[0x08, index]])).unwrap();
                input
            })
            .collect();
        Self {
            root,
            audio,
            executable,
            inputs,
        }
    }

    fn started(&self) -> Vec<(i32, PathBuf)> {
        self.inputs
            .iter()
            .filter_map(|input| {
                let marker = std::fs::read_to_string(input.with_extension("opus.started")).ok()?;
                let mut lines = marker.lines();
                Some((lines.next()?.parse().ok()?, PathBuf::from(lines.next()?)))
            })
            .collect()
    }

    async fn wait_for_parallel_jobs(&self) {
        time::timeout(Duration::from_secs(3), async {
            while self.started().len() < 2 {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("two encoders should start before either finishes");
        assert_eq!(
            self.started().len(),
            2,
            "parallel job limit must be respected"
        );
    }
}

#[cfg(unix)]
impl Drop for FakeVoiceEncoder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_runs_in_parallel_and_loads_all_clips() {
    let encoder = FakeVoiceEncoder::new();
    let shutdown = Shutdown::new();
    let load = VoiceLibrary::load_with_options(
        encoder.audio.to_str().unwrap(),
        true,
        20,
        &shutdown,
        &encoder.executable,
        2,
    );
    let release = async {
        encoder.wait_for_parallel_jobs().await;
        for input in &encoder.inputs {
            std::fs::write(input.with_extension("opus.release"), b"").unwrap();
        }
    };
    let (library, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(load, release)
    })
    .await
    .unwrap();
    let library = library.unwrap().unwrap();
    assert_eq!(library.clips.len(), encoder.inputs.len());
    for (clip, input) in library.clips.iter().zip(&encoder.inputs) {
        assert_eq!(&clip.path, input);
        assert_eq!(clip.packets.packets.len(), 1);
    }
    assert_eq!(encoder.started().len(), encoder.inputs.len());
    assert!(encoder.started().iter().all(|(_, output)| !output.exists()));
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_cancellation_kills_active_jobs_and_skips_queue() {
    let encoder = FakeVoiceEncoder::new();
    let shutdown = Shutdown::new();
    let load = VoiceLibrary::load_with_options(
        encoder.audio.to_str().unwrap(),
        true,
        20,
        &shutdown,
        &encoder.executable,
        2,
    );
    let cancel = async {
        encoder.wait_for_parallel_jobs().await;
        shutdown.request();
    };
    let (library, ()) = time::timeout(Duration::from_secs(5), async { tokio::join!(load, cancel) })
        .await
        .unwrap();
    assert!(library.unwrap().is_none());
    let started = encoder.started();
    assert_eq!(
        started.len(),
        2,
        "queued files must not start after cancellation"
    );
    for (pid, output) in started {
        assert!(!output.exists(), "cancelled output should be removed");
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "encoder must be reaped");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn voice_file_loading_keeps_shutdown_responsive_on_one_worker() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let encoder = FakeVoiceEncoder::new();
    let fifo = encoder.root.join("blocked.opus");
    let fifo_path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_path.as_ptr(), 0o600) }, 0);
    let shutdown = Shutdown::new();
    let writer_shutdown = shutdown.clone();
    let ready = Arc::new(Notify::new());
    let writer_ready = ready.clone();
    let writer = std::thread::spawn(move || {
        let mut file = std::fs::OpenOptions::new().write(true).open(&fifo).unwrap();
        writer_ready.notify_one();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !writer_shutdown.is_requested() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        // Always release the reader, including if a regression blocks the async worker.
        file.write_all(&build_ogg_page(&[&[0x08]])).unwrap();
    });
    let fifo = encoder.root.join("blocked.opus");
    let load = OggOpusPackets::load(&fifo, &shutdown);
    let cancel = async {
        ready.notified().await;
        shutdown.request();
    };
    let (result, ()) = tokio::join!(load, cancel);
    writer.join().unwrap();
    assert!(format!("{:#}", result.unwrap_err()).contains("voice audio loading cancelled"));
    assert!(shutdown.is_requested());
}

#[cfg(unix)]
#[tokio::test]
async fn voice_reencode_reports_final_progress_for_short_clips() {
    // Tracing callsite registration in concurrent tests can suppress captured events.
    // Isolate this logging assertion while keeping the subscriber scoped to the test.
    const ISOLATED: &str = "BASIS_VOICE_PROGRESS_TEST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::voice::voice_reencode_reports_final_progress_for_short_clips",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    #[derive(Clone)]
    struct CapturedLog(Arc<StdMutex<Vec<u8>>>);

    impl Write for CapturedLog {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let encoder = FakeVoiceEncoder::new();
    let input = &encoder.inputs[0];
    std::fs::write(input.with_extension("opus.release"), b"").unwrap();
    let captured = CapturedLog(Arc::new(StdMutex::new(Vec::new())));
    let log_writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(move || log_writer.clone())
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    // Other tests may register these callsites without a subscriber before this test runs.
    tracing::callsite::rebuild_interest_cache();
    let shutdown = Shutdown::new();
    let packets = OggOpusPackets::load_reencoded(input, 20, &shutdown, &encoder.executable)
        .await
        .unwrap();
    assert_eq!(packets.packets.len(), 1);
    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let expected = format!(
        "voice re-encoding progress {}: audio_time=00:00:02.000000 speed=2x",
        input.display()
    );
    assert!(log.contains(&expected), "{log}");
}

#[test]
fn ogg_opus_parser_reconstructs_packet_across_pages() {
    let mut bytes = Vec::new();
    bytes.extend(build_ogg_page_from_segments(&[255], &[1; 255]));
    bytes.extend(build_ogg_page_from_segments(&[3], &[2, 3, 4]));
    let packets = OggOpusPackets::parse(&bytes).unwrap();
    let mut expected = vec![1; 255];
    expected.extend_from_slice(&[2, 3, 4]);
    assert_eq!(packets.packets[0].data, expected);
}

#[test]
fn ogg_opus_parser_rejects_malformed_pages() {
    assert!(OggOpusPackets::parse(b"not ogg").is_err());
}

#[test]
fn opus_packet_duration_parses_common_frame_sizes() {
    assert_eq!(opus_packet_duration_ms(&[0x08]), Some(20));
    assert_eq!(opus_packet_duration_ms(&[0x10]), Some(40));
    assert_eq!(opus_packet_duration_ms(&[0x18]), Some(60));
    assert_eq!(opus_packet_duration_ms(&[0x09]), Some(40));
    assert_eq!(opus_packet_duration_ms(&[0x0b, 0x03]), Some(60));
    assert_eq!(opus_packet_duration_ms(&[0xf8]), Some(20));
}

#[test]
fn voice_speaker_target_uses_ceil_and_clamping() {
    assert_eq!(voice_speaker_target(250, 10), 25);
    assert_eq!(voice_speaker_target(1, 10), 1);
    assert_eq!(voice_speaker_target(250, 0), 0);
    assert_eq!(voice_speaker_target(3, 250), 3);
}

#[test]
fn eof_replacement_prefers_another_peer_when_available() {
    let connected = [1, 2, 3];
    let active = HashSet::new();
    let avoid = HashSet::from([1]);
    let replacement = choose_next_speaker(&connected, &active, &avoid).unwrap();
    assert_ne!(replacement, 1);
}

fn build_ogg_page(packets: &[&[u8]]) -> Vec<u8> {
    let mut segments = Vec::new();
    let mut data = Vec::new();
    for packet in packets {
        assert!(packet.len() < 255);
        segments.push(packet.len() as u8);
        data.extend_from_slice(packet);
    }
    build_ogg_page_from_segments(&segments, &data)
}

fn build_ogg_page_from_segments(segments: &[u8], data: &[u8]) -> Vec<u8> {
    let mut page = vec![0; 27];
    page[0..4].copy_from_slice(b"OggS");
    page[26] = segments.len() as u8;
    page.extend_from_slice(segments);
    page.extend_from_slice(data);
    page
}
