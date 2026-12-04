//! Opt-in real video-cache and screen-share transport workloads; no decode/render loop.
use crate::client::BasisClient;
use anyhow::{ensure, Context, Result};
use basis_protocol::{
    channels,
    io::{NetReader, NetWriter},
    messages::{BasisMessageSubscribe, BasisSerialize, NetIdMessage, SceneDataMessage},
    screen_share as ss, video_clip as vc,
};
use basis_transport::DeliveryMethod;
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Write,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex as AsyncMutex, time};
const MAX_SOURCE_PENDING: usize = 512;
const LATENCY_BINS: usize = 180_001;

#[derive(Debug, Clone)]
pub struct MediaBenchmarkOptions {
    pub config_path: PathBuf,
    pub ip: String,
    pub port: u16,
    pub clients: usize,
    pub shares: usize,
    pub mode: String,
    pub fixture: PathBuf,
    pub output: PathBuf,
    pub start_file: PathBuf,
    pub window_seconds: u64,
    pub timeout_seconds: u64,
}
struct EncodedFrame {
    bytes: Vec<u8>,
    key: bool,
}
struct Progress {
    bits: Vec<u64>,
    remaining: Vec<u16>,
    words: usize,
}
impl Progress {
    fn new(clients: usize, chunks: usize) -> Self {
        let words = chunks.div_ceil(64);
        Self {
            bits: vec![0; clients * words],
            remaining: vec![u16::try_from(chunks).expect("bounded media chunk count"); clients],
            words,
        }
    }
    fn receive(&mut self, receiver: usize, index: usize) -> (bool, bool) {
        let slot = receiver * self.words + index / 64;
        let mask = 1u64 << (index % 64);
        if self.bits[slot] & mask != 0 {
            return (false, false);
        }
        self.bits[slot] |= mask;
        self.remaining[receiver] -= 1;
        (true, self.remaining[receiver] == 0)
    }
    fn missing(&self, receiver: usize, count: usize) -> Vec<usize> {
        (0..count)
            .filter(|i| self.bits[receiver * self.words + i / 64] & (1u64 << (i % 64)) == 0)
            .collect()
    }
}
struct LiveFrame {
    sent: Instant,
    progress: Progress,
    sample: Option<Vec<u8>>,
}
struct Owner {
    clip: Progress,
    clip_started: Option<Instant>,
    offers: Vec<bool>,
    requested: Vec<bool>,
    clip_sample: Vec<u8>,
    frames: HashMap<u32, LiveFrame>,
    samples: BTreeMap<u32, Vec<u8>>,
    coverage: Vec<u64>,
    raw_chunks: u64,
    unique_chunks: u64,
    duplicates: u64,
    integrity_errors: u64,
    complete_frames: u64,
    source_frames: u64,
    source_chunks: u64,
    source_bytes: u64,
    source_backpressure: u64,
    source_late: u64,
    upload_retries: u64,
    offer_retries: u64,
}
pub(crate) struct MediaBenchmarkSession {
    options: MediaBenchmarkOptions,
    clip: Vec<u8>,
    frames: Vec<EncodedFrame>,
    ivf_header: Vec<u8>,
    pub(crate) net_ids: Vec<AtomicU16>,
    policies: Vec<AtomicBool>,
    accepted: Vec<AtomicBool>,
    viewers: Vec<AtomicUsize>,
    cache_states: Vec<AtomicU8>,
    owners: Vec<Mutex<Owner>>,
    owner_peers: OnceLock<Vec<u16>>,
    peer_owners: OnceLock<HashMap<u16, usize>>,
    malformed: AtomicU64,
    send_errors: AtomicU64,
    refusals: AtomicU64,
    congestion: AtomicU64,
    key_requests: AtomicU64,
    late_chunks: AtomicU64,
    self_relays: AtomicU64,
    hist: Vec<AtomicU64>,
    latency_count: AtomicU64,
    max_latency_us: AtomicU64,
    errors: Mutex<Vec<String>>,
    output: Mutex<std::io::BufWriter<File>>,
}
fn load_ivf(bytes: &[u8]) -> Result<(Vec<u8>, Vec<EncodedFrame>)> {
    ensure!(
        bytes.len() >= 32 && &bytes[..4] == b"DKIF" && &bytes[8..12] == b"VP80",
        "expected VP8 IVF fixture"
    );
    ensure!(
        u16::from_le_bytes(bytes[6..8].try_into()?) == 32,
        "unsupported IVF header"
    );
    ensure!(
        u16::from_le_bytes(bytes[12..14].try_into()?) == 1280
            && u16::from_le_bytes(bytes[14..16].try_into()?) == 720,
        "expected720p"
    );
    ensure!(
        u32::from_le_bytes(bytes[16..20].try_into()?) == 30
            && u32::from_le_bytes(bytes[20..24].try_into()?) == 1,
        "expected30fps"
    );
    let mut offset = 32;
    let mut frames = Vec::new();
    while offset < bytes.len() {
        ensure!(offset + 12 <= bytes.len(), "truncated IVF frame header");
        let len = u32::from_le_bytes(bytes[offset..offset + 4].try_into()?) as usize;
        offset += 12;
        ensure!(
            len > 0 && len <= ss::MAX_FRAME_BYTES && offset + len <= bytes.len(),
            "invalid IVF frame size"
        );
        let data = bytes[offset..offset + len].to_vec();
        let key = data[0] & 1 == 0;
        frames.push(EncodedFrame { bytes: data, key });
        offset += len;
    }
    ensure!(
        !frames.is_empty() && frames[0].key,
        "fixture must begin at keyframe"
    );
    Ok((bytes[..32].to_vec(), frames))
}
fn clip_id(owner: usize) -> vc::ClipId {
    let mut id = [0x4d; 16];
    id[8..].copy_from_slice(&(owner as u64).to_le_bytes());
    id
}
fn clip_owner(payload: &[u8], shares: usize) -> Option<usize> {
    if payload.len() < 17 || payload[1..9] != [0x4d; 8] {
        return None;
    }
    let n = u64::from_le_bytes(payload[9..17].try_into().ok()?) as usize;
    (n < shares).then_some(n)
}
impl MediaBenchmarkSession {
    pub(crate) fn new(options: MediaBenchmarkOptions) -> Result<Arc<Self>> {
        ensure!(
            options.clients >= 2
                && options.clients <= 500
                && options.shares > 0
                && options.shares <= options.clients,
            "invalid clients/shares"
        );
        ensure!(
            matches!(options.mode.as_str(), "clip" | "live")
                && (1..=60).contains(&options.window_seconds)
                && (1..=600).contains(&options.timeout_seconds),
            "invalid media options"
        );
        let bytes = std::fs::read(&options.fixture)?;
        ensure!(bytes.len() <= 16 * 1024 * 1024, "fixture exceeds16MiB");
        let (clip, ivf_header, frames) = if options.mode == "clip" {
            ensure!(!bytes.is_empty(), "empty clip");
            (bytes, Vec::new(), Vec::new())
        } else {
            let (h, f) = load_ivf(&bytes)?;
            (Vec::new(), h, f)
        };
        let chunks = clip.len().div_ceil(vc::CHUNK_BYTES).max(1);
        let output = Mutex::new(std::io::BufWriter::new(File::create(&options.output)?));
        let owners = (0..options.shares)
            .map(|owner| {
                Mutex::new(Owner {
                    clip: Progress::new(options.clients, chunks),
                    clip_started: None,
                    offers: vec![false; options.clients],
                    requested: vec![false; options.clients],
                    clip_sample: if owner == 0 {
                        vec![0; clip.len()]
                    } else {
                        Vec::new()
                    },
                    frames: HashMap::new(),
                    samples: BTreeMap::new(),
                    coverage: vec![0; options.clients],
                    raw_chunks: 0,
                    unique_chunks: 0,
                    duplicates: 0,
                    integrity_errors: 0,
                    complete_frames: 0,
                    source_frames: 0,
                    source_chunks: 0,
                    source_bytes: 0,
                    source_backpressure: 0,
                    source_late: 0,
                    upload_retries: 0,
                    offer_retries: 0,
                })
            })
            .collect();
        Ok(Arc::new(Self {
            net_ids: (0..options.clients)
                .map(|_| AtomicU16::new(u16::MAX))
                .collect(),
            policies: (0..options.clients)
                .map(|_| AtomicBool::new(false))
                .collect(),
            accepted: (0..options.shares)
                .map(|_| AtomicBool::new(false))
                .collect(),
            viewers: (0..options.shares).map(|_| AtomicUsize::new(0)).collect(),
            cache_states: (0..options.shares).map(|_| AtomicU8::new(0)).collect(),
            owners,
            owner_peers: OnceLock::new(),
            peer_owners: OnceLock::new(),
            malformed: AtomicU64::new(0),
            send_errors: AtomicU64::new(0),
            refusals: AtomicU64::new(0),
            congestion: AtomicU64::new(0),
            key_requests: AtomicU64::new(0),
            late_chunks: AtomicU64::new(0),
            self_relays: AtomicU64::new(0),
            hist: (0..LATENCY_BINS).map(|_| AtomicU64::new(0)).collect(),
            latency_count: AtomicU64::new(0),
            max_latency_us: AtomicU64::new(0),
            errors: Mutex::new(Vec::new()),
            output,
            clip,
            frames,
            ivf_header,
            options,
        }))
    }
    pub(crate) fn note_net_id(&self, index: usize, name: &str, id: u16) {
        if name == vc::MANAGER_IDENTIFIER {
            self.net_ids[index].store(id, Ordering::Relaxed)
        }
    }
    fn error(&self, text: String) {
        let mut errors = self.errors.lock().unwrap();
        if errors.len() < 32 {
            errors.push(text)
        }
    }
    fn latency(&self, sent: Instant) {
        let us = sent.elapsed().as_micros() as u64;
        self.hist[((us / 1000) as usize).min(LATENCY_BINS - 1)].fetch_add(1, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.max_latency_us.fetch_max(us, Ordering::Relaxed);
    }
    pub(crate) fn observe(&self, receiver: usize, channel: u8, bytes: &[u8]) {
        if receiver >= self.options.clients {
            return;
        }
        if matches!(
            channel,
            channels::PLUGIN_RELIABLE | channels::PLUGIN_SEQUENCED | channels::PLUGIN_UNRELIABLE
        ) && bytes.len() >= 3
        {
            let id = u16::from_le_bytes([bytes[0], bytes[1]]);
            if id == ss::CONTROL_ID {
                match bytes[2] {
                    ss::POLICY => self.policies[receiver].store(true, Ordering::Relaxed),
                    ss::ACCEPTED if receiver < self.options.shares => {
                        self.accepted[receiver].store(true, Ordering::Relaxed)
                    }
                    ss::VIEWERS if receiver < self.options.shares && bytes.len() >= 5 => {
                        // This workload only adds viewers before its final STOP. The
                        // headless receive path can observe reliable controls out of order;
                        // a late older count must not erase evidence that all viewers joined.
                        self.viewers[receiver].fetch_max(
                            u16::from_le_bytes([bytes[3], bytes[4]]) as usize,
                            Ordering::Relaxed,
                        );
                    }
                    ss::REFUSED => {
                        self.refusals.fetch_add(1, Ordering::Relaxed);
                    }
                    ss::CONGESTION => {
                        self.congestion.fetch_add(1, Ordering::Relaxed);
                    }
                    ss::KEYFRAME => {
                        self.key_requests.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
                return;
            }
            if id == ss::MEDIA_ID && self.options.mode == "live" {
                self.observe_live(receiver, bytes);
                return;
            }
        }
        if self.options.mode == "clip"
            && matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER)
            && bytes.len() >= 5
            && u16::from_le_bytes([bytes[2], bytes[3]])
                == self.net_ids[receiver].load(Ordering::Relaxed)
        {
            self.observe_clip(receiver, &bytes[4..]);
        }
    }
    fn observe_clip(&self, receiver: usize, payload: &[u8]) {
        let Some(owner) = clip_owner(payload, self.options.shares) else {
            return;
        };
        if payload[0] == vc::Opcode::CacheState as u8 && payload.len() >= 18 && receiver == owner {
            self.cache_states[owner].store(payload[17], Ordering::Relaxed);
            if payload[17] == vc::CacheState::Held as u8 {
                self.owners[owner].lock().unwrap().source_frames = 1;
            }
            return;
        }
        if payload[0] == vc::Opcode::CacheOffer as u8 {
            if payload.len() < vc::OFFER_FIXED_BYTES
                || i32::from_le_bytes(payload[17..21].try_into().unwrap()) != self.clip.len() as i32
            {
                self.malformed.fetch_add(1, Ordering::Relaxed);
            } else {
                self.owners[owner].lock().unwrap().offers[receiver] = true;
            }
            return;
        }
        if payload[0] != vc::Opcode::Chunk as u8 {
            return;
        }
        if receiver == owner {
            self.self_relays.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let Ok((_, index)) = vc::read_chunk_header(payload) else {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Ok(index) = usize::try_from(index) else {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let offset = index.saturating_mul(vc::CHUNK_BYTES);
        let mut state = self.owners[owner].lock().unwrap();
        state.raw_chunks += 1;
        if offset >= self.clip.len()
            || payload[vc::CHUNK_HEADER_BYTES..]
                != self.clip[offset..(offset + vc::CHUNK_BYTES).min(self.clip.len())]
        {
            state.integrity_errors += 1;
            return;
        }
        let (unique, complete) = state.clip.receive(receiver, index);
        if !unique {
            state.duplicates += 1;
            return;
        }
        state.unique_chunks += 1;
        if owner == 0 && receiver == 1 {
            state.clip_sample[offset..(offset + vc::CHUNK_BYTES).min(self.clip.len())]
                .copy_from_slice(&payload[vc::CHUNK_HEADER_BYTES..]);
        }
        if complete {
            state.coverage[receiver] += 1;
            state.complete_frames += 1;
            if let Some(started) = state.clip_started {
                self.latency(started)
            }
        }
    }
    fn observe_live(&self, receiver: usize, bytes: &[u8]) {
        if bytes.len() < 5 {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let peer = u16::from_le_bytes([bytes[2], bytes[3]]);
        let Some(&owner) = self.peer_owners.get().and_then(|m| m.get(&peer)) else {
            return;
        };
        if receiver == owner {
            self.self_relays.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let mut reader = NetReader::new(&bytes[4..]);
        let Ok(h) = ss::ChunkHeader::read(&mut reader) else {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if h.sequence == 0 || h.kind != ss::KIND_VIDEO {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let expected = &self.frames[(h.sequence as usize - 1) % self.frames.len()];
        let offset = h.index as usize * ss::MAX_CHUNK_PAYLOAD;
        let mut state = self.owners[owner].lock().unwrap();
        state.raw_chunks += 1;
        if h.count as usize != expected.bytes.len().div_ceil(ss::MAX_CHUNK_PAYLOAD)
            || offset >= expected.bytes.len()
            || reader.remaining_slice()
                != &expected.bytes
                    [offset..(offset + ss::MAX_CHUNK_PAYLOAD).min(expected.bytes.len())]
            || h.flags != if expected.key { ss::FLAG_KEY } else { 0 }
            || (h.index == 0 && (h.total_length != expected.bytes.len() as i32
                || h.pts_us != (h.sequence as i64 - 1) * 1_000_000 / 30))
        {
            state.integrity_errors += 1;
            return;
        }
        let Some(frame) = state.frames.get_mut(&h.sequence) else {
            self.late_chunks.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let (unique, complete) = frame.progress.receive(receiver, h.index as usize);
        if !unique {
            state.duplicates += 1;
            return;
        }
        if owner == 0 && receiver == 1 {
            if let Some(sample) = &mut frame.sample {
                sample[offset..(offset + ss::MAX_CHUNK_PAYLOAD).min(expected.bytes.len())]
                    .copy_from_slice(reader.remaining_slice());
            }
        }
        let sent = frame.sent;
        let sample = if complete && receiver == 1 {
            frame.sample.take()
        } else {
            None
        };
        state.unique_chunks += 1;
        if complete {
            state.coverage[receiver] += 1;
            state.complete_frames += 1;
            self.latency(sent);
            if let Some(sample) = sample {
                state.samples.insert(h.sequence, sample);
            }
        }
    }
    fn snapshot(&self, event: &str, connected: usize) -> serde_json::Value {
        let mut totals = [0u64; 13];
        let mut completed_pairs = 0;
        let mut held = 0;
        let mut minimum_pair_ratio = 1.0f64;
        let mut qualifying_pairs = 0;
        let mut minimum_source_ratio = 1.0f64;
        for (owner, mutex) in self.owners.iter().enumerate() {
            let s = mutex.lock().unwrap();
            let values = [
                s.raw_chunks,
                s.unique_chunks,
                s.duplicates,
                s.integrity_errors,
                s.complete_frames,
                s.source_frames,
                s.source_chunks,
                s.source_bytes,
                s.source_backpressure,
                s.source_late,
                s.upload_retries,
                s.frames.len() as u64,
                s.offer_retries,
            ];
            for (i, n) in values.iter().enumerate() {
                totals[i] += n;
            }
            completed_pairs += s
                .coverage
                .iter()
                .enumerate()
                .filter(|(i, n)| *i != owner && **n > 0)
                .count();
            if self.options.mode == "live" {
                minimum_source_ratio = minimum_source_ratio.min(s.source_frames as f64 / (self.options.window_seconds * 30) as f64);
            }
            for (receiver, completed) in s.coverage.iter().enumerate() {
                if receiver == owner { continue; }
                let ratio = if self.options.mode == "clip" { if *completed > 0 { 1.0 } else { 0.0 } }
                    else if s.source_frames == 0 { 0.0 } else { *completed as f64 / s.source_frames as f64 };
                minimum_pair_ratio = minimum_pair_ratio.min(ratio);
                if ratio >= 0.99 { qualifying_pairs += 1; }
            }
            held += usize::from(
                self.cache_states[owner].load(Ordering::Relaxed) == vc::CacheState::Held as u8,
            );
        }
        let count = self.latency_count.load(Ordering::Relaxed);
        let quantile = |q: f64| {
            let target = (count as f64 * q).ceil() as u64;
            let mut sum = 0;
            if count == 0 {
                return None;
            }
            for (i, n) in self.hist.iter().enumerate() {
                sum += n.load(Ordering::Relaxed);
                if sum >= target {
                    return Some(i);
                }
            }
            None
        };
        let source_target = if self.options.mode == "live" {
            self.options.shares as u64 * self.options.window_seconds * 30
        } else {
            self.options.shares as u64
        };
        let expected_frames = if self.options.mode == "live" {
            totals[5] * (self.options.clients as u64 - 1)
        } else {
            (self.options.shares * (self.options.clients - 1)) as u64
        };
        let errors = self.errors.lock().unwrap().clone();
        let valid = connected == self.options.clients
            && completed_pairs == self.options.shares * (self.options.clients - 1)
            && totals[3] == 0
            && self.malformed.load(Ordering::Relaxed) == 0
            && self.send_errors.load(Ordering::Relaxed) == 0
            && self.self_relays.load(Ordering::Relaxed) == 0
            && self.refusals.load(Ordering::Relaxed) == 0
            && errors.is_empty()
            && if self.options.mode == "clip" {
                held == self.options.shares
            } else {
                minimum_source_ratio >= 0.95
                    && totals[5] as f64 >= source_target as f64 * 0.95
                    && expected_frames > 0
                    && totals[4] as f64 >= expected_frames as f64 * 0.99
                    && qualifying_pairs == self.options.shares * (self.options.clients - 1)
            };
        let mut value = json!({"event":event,"unix_seconds":SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64(),"mode":self.options.mode,"clients":self.options.clients,"shares":self.options.shares,"connected":connected,"registered_clients":if self.options.mode=="clip"{self.net_ids.iter().filter(|n|n.load(Ordering::Relaxed)!=u16::MAX).count()}else{self.policies.iter().filter(|n|n.load(Ordering::Relaxed)).count()},"accepted_shares":self.accepted.iter().filter(|n|n.load(Ordering::Relaxed)).count(),"shares_with_all_viewers":self.viewers.iter().filter(|n|n.load(Ordering::Relaxed)==self.options.clients-1).count(),"expected_pairs":self.options.shares*(self.options.clients-1),"completed_pairs":completed_pairs,"uploads_held":held,"received_chunks":totals[0],"unique_chunks":totals[1],"duplicates":totals[2],"integrity_errors":totals[3],"complete_frames":totals[4],"source_frames":totals[5],"source_frames_nominal":source_target,"source_chunks":totals[6],"source_bytes":totals[7],"source_backpressure_skipped_frames":totals[8],"source_late_skipped_frames":totals[9],"upload_retry_rounds":totals[10],"tracked_frames":totals[11],"expected_frame_deliveries":expected_frames,"send_errors":self.send_errors.load(Ordering::Relaxed),"malformed":self.malformed.load(Ordering::Relaxed),"refusals":self.refusals.load(Ordering::Relaxed),"congestion":self.congestion.load(Ordering::Relaxed),"keyframe_requests":self.key_requests.load(Ordering::Relaxed),"untracked_late_chunks":self.late_chunks.load(Ordering::Relaxed),"self_relays":self.self_relays.load(Ordering::Relaxed),"latency_ms":{"p50":quantile(0.5),"p95":quantile(0.95),"p99":quantile(0.99),"max":self.max_latency_us.load(Ordering::Relaxed)as f64/1000.,"count":count,"histogram_bin_ms":1,"overflow_at_ms":LATENCY_BINS-1},"errors":errors,"valid":valid});
        value["pairs_at_least_99_percent"] = json!(qualifying_pairs);
        value["minimum_pair_delivery_ratio"] = json!(minimum_pair_ratio);
        value["minimum_source_frame_ratio"] = json!(minimum_source_ratio);
        value["offer_retry_rounds"] = json!(totals[12]);
        if event == "setup_or_workload_failed" {
            value["viewer_counts"] = json!(self.viewers.iter().map(|n| n.load(Ordering::Relaxed)).collect::<Vec<_>>());
        }
        value
    }
    fn emit(&self, event: &str, clients: &[Arc<BasisClient>]) -> Result<serde_json::Value> {
        let connected = clients
            .iter()
            .filter(|c| c.connected.load(Ordering::Relaxed))
            .count();
        let value = self.snapshot(event, connected);
        let mut output = self.output.lock().unwrap();
        serde_json::to_writer(&mut *output, &value)?;
        writeln!(output)?;
        output.flush()?;
        Ok(value)
    }
    fn write_samples(&self) -> Result<()> {
        let dir = self.options.output.parent().context("output parent")?;
        let state = self.owners[0].lock().unwrap();
        if self.options.mode == "clip" {
            if state.coverage[1] > 0 {
                std::fs::write(dir.join("received-clip-owner0.mp4"), &state.clip_sample)?;
            }
        } else if !state.samples.is_empty() {
            let mut header = self.ivf_header.clone();
            header[24..28].copy_from_slice(&(state.samples.len() as u32).to_le_bytes());
            let mut file = File::create(dir.join("received-live-owner0.ivf"))?;
            file.write_all(&header)?;
            for (seq, data) in &state.samples {
                file.write_all(&(data.len() as u32).to_le_bytes())?;
                file.write_all(&(*seq as u64 - 1).to_le_bytes())?;
                file.write_all(data)?;
            }
        }
        Ok(())
    }
}
async fn scene(
    client: &BasisClient,
    session: &MediaBenchmarkSession,
    bytes: Vec<u8>,
) -> Result<()> {
    let mut w = NetWriter::new();
    SceneDataMessage {
        message_index: session.net_ids[client.index].load(Ordering::Relaxed),
        recipients: vec![client.remote_peer_id().await.context("missing peer")?],
        payload: bytes,
    }
    .serialize(&mut w)?;
    client
        .send_reliable_ordered(channels::DIRECT_SCENE_SERVER, w.as_slice())
        .await
}
async fn plugin(client: &BasisClient, sub: u8, body: &[u8]) -> Result<()> {
    let mut p = vec![];
    p.extend(ss::CONTROL_ID.to_le_bytes());
    p.push(sub);
    p.extend(body);
    client
        .send_reliable_ordered(channels::PLUGIN_RELIABLE, &p)
        .await
}
async fn wait_until(
    deadline: time::Instant,
    shutdown: &AtomicBool,
    mut condition: impl FnMut() -> bool,
) -> Result<()> {
    while !condition() {
        ensure!(!shutdown.load(Ordering::Relaxed), "workload cancelled");
        ensure!(time::Instant::now() < deadline, "readiness timeout");
        time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}
async fn upload_clip(
    client: Arc<BasisClient>,
    session: Arc<MediaBenchmarkSession>,
    until: time::Instant,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let owner = client.index;
    let id = clip_id(owner);
    let mut offer = vec![vc::Opcode::Offer as u8];
    offer.extend(id);
    offer.extend((session.clip.len() as i32).to_le_bytes());
    offer.extend([0, 0]);
    offer.extend([0; 32]);
    offer.extend(0u16.to_le_bytes());
    session.owners[owner].lock().unwrap().clip_started = Some(Instant::now());
    // Admission to the bounded disk worker can decline an Offer. Repeat only
    // before Upload/Held; admitted entries are never reset or offered again.
    let mut offers = 0;
    while session.cache_states[owner].load(Ordering::Relaxed) < vc::CacheState::Upload as u8 {
        ensure!(!shutdown.load(Ordering::Relaxed), "workload cancelled");
        ensure!(time::Instant::now() < until, "clip offer admission timeout");
        scene(&client, &session, offer.clone()).await?;
        if offers > 0 { session.owners[owner].lock().unwrap().offer_retries += 1; }
        offers += 1;
        let retry_at = (time::Instant::now() + Duration::from_secs(2)).min(until);
        while session.cache_states[owner].load(Ordering::Relaxed) < vc::CacheState::Upload as u8
            && time::Instant::now() < retry_at && !shutdown.load(Ordering::Relaxed) {
            time::sleep(Duration::from_millis(20)).await;
        }
    }
    let started = time::Instant::now();
    let mut round = 0;
    while session.cache_states[owner].load(Ordering::Relaxed) != vc::CacheState::Held as u8
        && time::Instant::now() < until
        && !shutdown.load(Ordering::Relaxed)
    {
        for (index, chunk) in session.clip.chunks(vc::CHUNK_BYTES).enumerate() {
            if session.cache_states[owner].load(Ordering::Relaxed) == vc::CacheState::Held as u8 {
                break;
            }
            wait_until(until, &shutdown, || {
                client
                    .pending_reliable
                    .try_lock()
                    .is_ok_and(|q| q.len() < MAX_SOURCE_PENDING)
            })
            .await?;
            if round == 0 {
                time::sleep_until(
                    started
                        + Duration::from_secs_f64(index as f64 * vc::CHUNK_BYTES as f64 / 250000.),
                )
                .await;
            }
            let mut data = vc::chunk_header(id, index);
            data.extend(chunk);
            scene(&client, &session, data).await?;
            let mut s = session.owners[owner].lock().unwrap();
            s.source_chunks += 1;
            s.source_bytes += chunk.len() as u64;
        }
        round += 1;
        if round > 1 {
            session.owners[owner].lock().unwrap().upload_retries += 1;
        }
        time::sleep(Duration::from_secs(2)).await;
    }
    ensure!(
        session.cache_states[owner].load(Ordering::Relaxed) == vc::CacheState::Held as u8,
        "clip upload never reached Held"
    );
    session.owners[owner].lock().unwrap().source_frames = 1;
    Ok(())
}
async fn publish_live(
    client: Arc<BasisClient>,
    session: Arc<MediaBenchmarkSession>,
    start: time::Instant,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let owner = client.index;
    let total = session.options.window_seconds * 30;
    let mut next = 0u64;
    while next < total && !shutdown.load(Ordering::Relaxed) {
        time::sleep_until(start + Duration::from_secs_f64(next as f64 / 30.)).await;
        let wall = (time::Instant::now()
            .saturating_duration_since(start)
            .as_secs_f64()
            * 30.) as u64;
        if wall >= total {
            session.owners[owner].lock().unwrap().source_late += total - next;
            break;
        }
        if wall > next {
            session.owners[owner].lock().unwrap().source_late += wall - next;
            next = wall;
        }
        let sequence = next as u32 + 1;
        let frame = &session.frames[next as usize % session.frames.len()];
        let chunks = frame.bytes.len().div_ceil(ss::MAX_CHUNK_PAYLOAD);
        next += 1;
        if client.pending_reliable.lock().await.len() + chunks > MAX_SOURCE_PENDING {
            session.owners[owner].lock().unwrap().source_backpressure += 1;
            continue;
        }
        {
            let mut s = session.owners[owner].lock().unwrap();
            s.source_frames += 1;
            s.source_bytes += frame.bytes.len() as u64;
            s.frames.insert(
                sequence,
                LiveFrame {
                    sent: Instant::now(),
                    progress: Progress::new(session.options.clients, chunks),
                    sample: if owner == 0 && sequence <= 30 {
                        Some(vec![0; frame.bytes.len()])
                    } else {
                        None
                    },
                },
            );
        }
        for (index, data) in frame.bytes.chunks(ss::MAX_CHUNK_PAYLOAD).enumerate() {
            let mut w = NetWriter::new();
            w.put_u16(ss::MEDIA_ID);
            ss::ChunkHeader {
                sequence,
                kind: ss::KIND_VIDEO,
                flags: if frame.key { ss::FLAG_KEY } else { 0 },
                index: index as u16,
                count: chunks as u16,
                pts_us: (sequence as i64 - 1) * 1_000_000 / 30,
                total_length: frame.bytes.len() as i32,
            }
            .serialize(&mut w)?;
            w.put_bytes(data);
            client
                .send_reliable_message(
                    ss::video_lane(index as u16),
                    w.as_slice(),
                    DeliveryMethod::ReliableUnordered,
                )
                .await?;
            session.owners[owner].lock().unwrap().source_chunks += 1;
        }
    }
    Ok(())
}
pub(crate) async fn run_workload(
    clients: Arc<AsyncMutex<Vec<Arc<BasisClient>>>>,
    session: Arc<MediaBenchmarkSession>,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let clients = clients.lock().await.clone();
    let result = run_inner(&clients, &session, &shutdown).await;
    if let Err(error) = &result {
        session.error(format!("{error:#}"));
        let _ = session.emit("setup_or_workload_failed", &clients);
    }
    shutdown.store(true, Ordering::Relaxed);
    result
}
async fn run_inner(
    clients: &[Arc<BasisClient>],
    s: &Arc<MediaBenchmarkSession>,
    shutdown: &Arc<AtomicBool>,
) -> Result<()> {
    ensure!(
        clients.len() == s.options.clients,
        "connected population does not match requested clients"
    );
    let setup_deadline = time::Instant::now() + Duration::from_secs(180);
    wait_until(setup_deadline, shutdown, || {
        clients
            .iter()
            .all(|c| c.connected.load(Ordering::Relaxed) && c.metadata_state().is_some())
    })
    .await?;
    let mut peers = Vec::new();
    for c in clients.iter().take(s.options.shares) {
        peers.push(c.remote_peer_id().await.context("owner peer missing")?);
    }
    s.peer_owners
        .set(peers.iter().enumerate().map(|(i, p)| (*p, i)).collect())
        .map_err(|_| anyhow::anyhow!("duplicate peer setup"))?;
    s.owner_peers
        .set(peers.clone())
        .map_err(|_| anyhow::anyhow!("duplicate setup"))?;
    if s.options.mode == "clip" {
        let mut w = NetWriter::new();
        NetIdMessage {
            player_id: vc::MANAGER_IDENTIFIER.to_owned(),
        }
        .serialize(&mut w)?;
        for c in clients {
            c.send_reliable_ordered(channels::NET_ID_ASSIGN, w.as_slice())
                .await?;
        }
        wait_until(setup_deadline, shutdown, || {
            s.net_ids
                .iter()
                .all(|n| n.load(Ordering::Relaxed) != u16::MAX)
        })
        .await?;
        for c in clients {
            let mut p = vec![vc::Opcode::CacheCatalog as u8];
            p.extend([0; 16]);
            scene(c, s, p).await?;
        }
        time::sleep(Duration::from_secs(2)).await;
    } else {
        let mut w = NetWriter::new();
        w.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe {
            ids: vec![ss::CONTROL_ID, ss::MEDIA_ID],
        }
        .serialize(&mut w)?;
        for c in clients {
            c.send_reliable_ordered(channels::REGISTRY_CONTROL, w.as_slice())
                .await?;
        }
        wait_until(setup_deadline, shutdown, || {
            s.policies.iter().all(|v| v.load(Ordering::Relaxed))
        })
        .await?;
        for c in clients.iter().take(s.options.shares) {
            let mut w = NetWriter::new();
            ss::StreamInfo {
                width: 1280,
                height: 720,
                fps: 30,
                has_audio: false,
                title: format!("load-share-{}", c.index),
            }
            .serialize(&mut w)?;
            ss::ScreenPose {
                position: [0.; 3],
                rotation: [0., 0., 0., 1.],
                scale: 1.,
            }
            .serialize(&mut w)?;
            plugin(c, ss::START, w.as_slice()).await?;
        }
        wait_until(setup_deadline, shutdown, || {
            s.accepted.iter().all(|v| v.load(Ordering::Relaxed))
                || s.refusals.load(Ordering::Relaxed) > 0
        })
        .await?;
        ensure!(
            s.refusals.load(Ordering::Relaxed) == 0,
            "live share refused"
        );
        for c in clients {
            for (owner, peer) in peers.iter().enumerate() {
                if c.index == owner {
                    continue;
                }
                let mut w = NetWriter::new();
                w.put_u16(*peer);
                w.put_bool(true);
                plugin(c, ss::WATCH, w.as_slice()).await?;
            }
        }
        wait_until(setup_deadline, shutdown, || {
            s.viewers
                .iter()
                .all(|v| v.load(Ordering::Relaxed) == s.options.clients - 1)
        })
        .await?;
    }
    s.emit("ready", clients)?;
    wait_until(
        time::Instant::now() + Duration::from_secs(180),
        shutdown,
        || s.options.start_file.exists(),
    )
    .await?;
    s.emit("measurement_start", clients)?;
    let start = time::Instant::now();
    let until = start + Duration::from_secs(s.options.timeout_seconds);
    let mut tasks = tokio::task::JoinSet::new();
    for client in clients.iter().take(s.options.shares) {
        let c = client.clone();
        let session = s.clone();
        let stop = shutdown.clone();
        tasks.spawn(async move {
            if session.options.mode == "clip" {
                upload_clip(c, session, until, stop).await
            } else {
                publish_live(c, session, start, stop).await
            }
        });
    }
    let mut retry = 0;
    let mut last_retry = start - Duration::from_secs(10);
    let mut last_sample = start - Duration::from_secs(2);
    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        let now = time::Instant::now();
        if s.options.mode == "clip" {
            let retry_due = now.duration_since(last_retry) >= Duration::from_secs(5);
            for ci in 0..clients.len() {
                let c = &clients[(ci + retry) % clients.len()];
                if c.pending_reliable.lock().await.len() > 4096 {
                    continue;
                }
                for owner in 0..s.options.shares {
                    if c.index == owner
                        || s.cache_states[owner].load(Ordering::Relaxed)
                            != vc::CacheState::Held as u8
                    {
                        continue;
                    }
                    let (missing, first) = {
                        let mut state = s.owners[owner].lock().unwrap();
                        if !state.offers[c.index] { continue; }
                        let missing = state.clip.missing(c.index, s.clip.len().div_ceil(vc::CHUNK_BYTES));
                        if missing.is_empty() { continue; }
                        let first = !state.requested[c.index];
                        if !first && !retry_due { continue; }
                        state.requested[c.index] = true;
                        (missing, first)
                    };
                    let mut request = vec![if first {vc::Opcode::CacheRequest} else {vc::Opcode::Need} as u8];
                    request.extend(clip_id(owner));
                    if !first {
                        let missing = &missing[..missing.len().min(512)];
                        request.extend((missing.len() as u16).to_le_bytes());
                        for i in missing { request.extend((*i as i32).to_le_bytes()); }
                    }
                    if let Err(e) = scene(c, s, request).await {
                        s.send_errors.fetch_add(1, Ordering::Relaxed);
                        s.error(e.to_string());
                    }
                }
            }
            if retry_due {
                retry += 1;
                last_retry = time::Instant::now();
            }
        }
        while let Some(task) = tasks.try_join_next() {
            match task {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    s.send_errors.fetch_add(1, Ordering::Relaxed);
                    s.error(e.to_string());
                }
                Err(e) => {
                    s.send_errors.fetch_add(1, Ordering::Relaxed);
                    s.error(e.to_string());
                }
            }
        }
        if now.duration_since(last_sample) < Duration::from_secs(1) {
            time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        last_sample = now;
        let row = s.emit("sample", clients)?;
        let done = if s.options.mode == "clip" {
            row["completed_pairs"].as_u64() == row["expected_pairs"].as_u64() || now >= until
        } else {
            now >= start + Duration::from_secs(s.options.window_seconds + 10)
        };
        if done {
            break;
        }
        time::sleep(Duration::from_millis(100)).await;
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    s.write_samples()?;
    s.emit("final", clients)?;
    if s.options.mode == "live" {
        for c in clients.iter().take(s.options.shares) {
            let _ = plugin(c, ss::STOP, &[]).await;
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn progress_counts_each_chunk_once_and_completes_last() {
        let mut p = Progress::new(3, 67);
        assert_eq!(p.receive(1, 66), (true, false));
        assert_eq!(p.receive(1, 66), (false, false));
        for i in 0..65 {
            assert_eq!(p.receive(1, i), (true, false));
        }
        assert_eq!(p.receive(1, 65), (true, true));
        assert!(p.missing(1, 67).is_empty());
        assert_eq!(p.missing(2, 67).len(), 67);
    }
    #[test]
    fn clip_ids_are_bounded_and_roundtrip() {
        for i in [0, 1, 249] {
            let mut data = vec![vc::Opcode::Chunk as u8];
            data.extend(clip_id(i));
            assert_eq!(clip_owner(&data, 250), Some(i));
        }
        assert_eq!(clip_owner(&[0; 17], 250), None);
    }
    #[test]
    fn invalid_or_truncated_ivf_is_rejected() {
        assert!(load_ivf(b"DKIF").is_err());
        let mut data = vec![0; 32];
        data[..4].copy_from_slice(b"DKIF");
        data[8..12].copy_from_slice(b"VP80");
        assert!(load_ivf(&data).is_err());
    }
    #[test]
    fn add_only_viewer_readiness_does_not_regress_on_late_control() {
        let dir = std::env::temp_dir().join(format!("basis-media-viewers-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let fixture = dir.join("clip.mp4");
        std::fs::write(&fixture, [1, 2, 3]).unwrap();
        let s = MediaBenchmarkSession::new(MediaBenchmarkOptions {
            config_path: Default::default(), ip: "127.0.0.1".into(), port: 4296,
            clients: 4, shares: 1, mode: "clip".into(), fixture,
            output: dir.join("events.jsonl"), start_file: dir.join("start"),
            window_seconds: 3, timeout_seconds: 10,
        }).unwrap();
        for count in [1u16, 3, 2] {
            let mut bytes = ss::CONTROL_ID.to_le_bytes().to_vec();
            bytes.push(ss::VIEWERS);
            bytes.extend(count.to_le_bytes());
            s.observe(0, channels::PLUGIN_RELIABLE, &bytes);
        }
        assert_eq!(s.viewers[0].load(Ordering::Relaxed), 3);
        std::fs::remove_dir_all(dir).unwrap();
    }

}
