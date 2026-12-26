#[cfg(target_os = "linux")]
use crate::client::BasisClient;
use crate::environment::ReceiveOptions;
#[cfg(target_os = "linux")]
use crate::packet_diagnostics::DropReason;
use crate::population::ManagedClients;
use crate::shutdown::Shutdown;
#[cfg(target_os = "linux")]
use crate::transport::parse_packet;
#[cfg(target_os = "linux")]
use crate::transport::LITENETLIB_MAX_MTU;
use crate::transport::{
    ACK_FLUSH_INTERVAL, PING_INTERVAL_TICKS, RESEND_INTERVAL_TICKS, SHARED_SNAPSHOT_REFRESH_TICKS,
};
#[cfg(target_os = "linux")]
use basis_transport::DEFAULT_WINDOW_SIZE;
#[cfg(target_os = "linux")]
use basis_transport::{
    dotnet_utc_ticks, PacketProperty, LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
};
#[cfg(target_os = "linux")]
use std::collections::HashMap;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
#[cfg(target_os = "linux")]
use std::os::fd::RawFd;
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
#[cfg(target_os = "linux")]
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::Weak;
#[cfg(target_os = "linux")]
use std::time::Duration;
#[cfg(target_os = "linux")]
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::time;
#[cfg(target_os = "linux")]
use tracing::{debug, info, warn};

#[cfg(target_os = "linux")]
const SHARED_RECEIVE_BATCH_CAPACITY: usize = 64;
#[cfg(target_os = "linux")]
const SHARED_RECEIVE_BATCH_MAX_PACKETS: usize = 1024;
#[cfg(target_os = "linux")]
const SHARED_RECEIVE_BATCH_MAX_BYTES: usize = 1024 * 1024;

#[cfg(target_os = "linux")]
#[derive(Debug)]
pub(crate) struct SharedReceivePacket {
    pub(crate) index: usize,
    pub(crate) fd: RawFd,
    pub(crate) client: Weak<BasisClient>,
    pub(crate) offset: usize,
    pub(crate) len: usize,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
pub(crate) struct SharedReceiveBatch {
    pub(crate) data: Vec<u8>,
    pub(crate) packets: Vec<SharedReceivePacket>,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
pub(crate) struct SharedReceiveRegistration {
    pub(crate) index: usize,
    pub(crate) fd: RawFd,
    pub(crate) client: Weak<BasisClient>,
}

#[cfg(target_os = "linux")]
fn enqueue_shared_receive_batch(
    batches: &mpsc::Sender<SharedReceiveBatch>,
    batch: SharedReceiveBatch,
) -> bool {
    match batches.try_send(batch) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(batch)) if shared_batch_requires_delivery(&batch) => {
            // The async consumer owns reliable fragment reassembly and ACK processing.
            // Keep the channel bounded while waiting for it to drain a slot.
            batches.blocking_send(batch).is_ok()
        }
        Err(mpsc::error::TrySendError::Full(batch)) => {
            for packet in &batch.packets {
                if let Some(client) = packet.client.upgrade() {
                    client
                        .hooks
                        .packet_diagnostics
                        .record(client.index, DropReason::SharedHandoffFull);
                }
            }
            true
        }
        Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
}

#[cfg(target_os = "linux")]
fn shared_batch_requires_delivery(batch: &SharedReceiveBatch) -> bool {
    batch.packets.iter().any(|packet| {
        packet
            .offset
            .checked_add(packet.len)
            .and_then(|end| batch.data.get(packet.offset..end))
            .and_then(|bytes| bytes.first())
            .is_some_and(|byte| {
                matches!(
                    byte & 0x1f,
                    value if value == PacketProperty::Channeled as u8
                        || value == PacketProperty::Ack as u8
                        || value == PacketProperty::ConnectAccept as u8
                        || value == PacketProperty::Disconnect as u8
                        || value == PacketProperty::PeerNotFound as u8
                        || value == PacketProperty::InvalidProtocol as u8
                )
            })
    })
}

#[cfg(target_os = "linux")]
pub(crate) fn shared_receive_registration_matches(
    registered_fd: RawFd,
    fd: RawFd,
    registered_client: &Weak<BasisClient>,
    client: &Arc<BasisClient>,
) -> bool {
    registered_fd == fd && Weak::ptr_eq(registered_client, &Arc::downgrade(client))
}

#[cfg(target_os = "linux")]
pub(crate) fn shared_receiver_mark_reliable(client: &BasisClient, bytes: &[u8]) {
    if bytes.len() < LITENETLIB_CHANNELED_HEADER_SIZE {
        client.record_unparsed_packet(bytes);
        return;
    }
    if bytes[0] & 0x1f != PacketProperty::Channeled as u8 {
        return;
    }
    let sequence = u16::from_le_bytes([bytes[1], bytes[2]]);
    let channel_id = bytes[3];
    client.accept_channeled_sequence(channel_id, sequence, bytes[0] & 0x80 != 0);
}

#[cfg(target_os = "linux")]
pub(crate) fn shared_receiver_send_pong(
    client: &BasisClient,
    fd: RawFd,
    first_byte: u8,
    sequence: u16,
) {
    let mut packet = [0u8; 11];
    packet[0] = PacketProperty::Pong as u8 | (first_byte & 0x60);
    packet[1..3].copy_from_slice(&sequence.to_le_bytes());
    packet[3..11].copy_from_slice(&dotnet_utc_ticks().to_le_bytes());
    let packet = match client.auth.seal_connected(&packet) {
        Ok(Some(sealed)) => sealed,
        Ok(None) => packet.to_vec(),
        Err(error) => {
            warn!(connection = client.index, %error, "failed to seal shared receiver pong");
            return;
        }
    };
    unsafe {
        libc::send(fd, packet.as_ptr().cast(), packet.len(), libc::MSG_DONTWAIT);
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn shared_receiver_send_mtu_ok(client: &BasisClient, fd: RawFd, packet: &mut [u8]) {
    let connection_number = client.transport.connection_number;
    if !(LITENETLIB_INITIAL_MTU..=LITENETLIB_MAX_MTU).contains(&packet.len())
        || packet[0] != (PacketProperty::MtuCheck as u8 | (connection_number << 5))
    {
        return;
    }
    let mtu = i32::from_le_bytes(packet[1..5].try_into().unwrap());
    if usize::try_from(mtu).ok() != Some(packet.len())
        || packet[13..packet.len() - 4].iter().any(|&byte| byte != 0)
        || packet[packet.len() - 4..] != packet[1..5]
    {
        return;
    }
    packet[0] = (packet[0] & 0xe0) | PacketProperty::MtuOk as u8;
    let packet = match client.auth.seal_connected(packet) {
        Ok(Some(sealed)) => sealed,
        Ok(None) => packet.to_vec(),
        Err(error) => {
            warn!(connection = client.index, %error, "failed to seal shared receiver MTU reply");
            return;
        }
    };
    unsafe {
        libc::send(fd, packet.as_ptr().cast(), packet.len(), libc::MSG_DONTWAIT);
    }
}

/// Keep control packets that must reach the async client state machine. Other reliable
/// load-sink payloads need only the persistent receive window and ACK bookkeeping.
#[cfg(target_os = "linux")]
fn shared_receiver_process_raw(client: &BasisClient, bytes: &[u8]) -> bool {
    let Some(packet) = parse_packet(bytes) else {
        client.record_unparsed_packet(bytes);
        return false;
    };
    match packet.property {
        PacketProperty::Ack => {
            if packet.payload.len() != (DEFAULT_WINDOW_SIZE - 1) / 8 + 2 {
                client
                    .hooks
                    .packet_diagnostics
                    .record(client.index, DropReason::InvalidAckSize);
                false
            } else {
                true
            }
        }
        PacketProperty::Channeled => {
            let channel = packet.channel_id.unwrap() / 4;
            // A message may start on the dedicated receiver and finish after
            // handoff. All fragments must reach that same reassembler, even on
            // channels whose completed application payload is intentionally ignored.
            if bytes[0] & 0x80 != 0
                || matches!(
                    channel,
                    basis_protocol::channels::AUTH_IDENTITY
                        | basis_protocol::channels::META_DATA
                        | basis_protocol::channels::NET_ID_ASSIGN
                        | basis_protocol::channels::NET_ID_ASSIGNS
                        | basis_protocol::channels::DELTA_AVATAR
                )
                || (channel == basis_protocol::channels::SCENE
                    && client.hooks.scene_session.is_some())
                || (channel == basis_protocol::channels::STORAGE
                    && client.hooks.persistence_session.is_some())
                || (matches!(
                    channel,
                    basis_protocol::channels::SCENE | basis_protocol::channels::DIRECT_SCENE_SERVER
                ) && client.hooks.image_benchmark.is_some())
            {
                // Do not mark this here: handle_channeled must see a new packet to apply it.
                // Assignment replies update per-client state, and reliable scene/cache payloads
                // feed only the explicitly enabled scene/image observers. All other reliable
                // load-sink traffic needs the receive window and ACK bookkeeping only.
                true
            } else {
                shared_receiver_mark_reliable(client, bytes);
                false
            }
        }
        _ => false,
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn shared_receiver_process_merged<'a>(
    client: &BasisClient,
    fd: RawFd,
    bytes: &'a [u8],
) -> Vec<&'a [u8]> {
    let mut forward = Vec::new();
    let mut observation_time = None;
    let mut pos = 1usize;
    while pos + 2 <= bytes.len() {
        let size = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        pos += 2;
        if size == 0 || pos + size > bytes.len() {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        let packet = &bytes[pos..pos + size];
        pos += size;
        let property = packet.first().copied().unwrap_or_default() & 0x1f;
        if matches!(
            PacketProperty::from_byte(packet.first().copied().unwrap_or_default()),
            Some(PacketProperty::Merged | PacketProperty::CompactMerged)
        ) {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        if property == PacketProperty::Unreliable as u8 {
            if packet.len() < 2 {
                client.record_unparsed_packet(packet);
            } else if let Some(diagnostics) = &client.hooks.voice_diagnostics {
                diagnostics.receive_with_time(packet[1], &packet[2..], &mut observation_time);
            }
            continue;
        }
        if shared_receiver_process_raw(client, packet) {
            forward.push(packet);
        }
        if property == PacketProperty::Ping as u8 && packet.len() >= 3 {
            let sequence = u16::from_le_bytes([packet[1], packet[2]]);
            shared_receiver_send_pong(client, fd, packet[0], sequence);
        }
    }
    if pos != bytes.len() {
        client
            .hooks
            .packet_diagnostics
            .record(client.index, DropReason::InvalidMerged);
    }
    forward
}

/// Compact unreliable entries are discarded without allocating; raw control packets
/// survive for async dispatch, and other raw reliable entries update the ACK window.
#[cfg(target_os = "linux")]
pub(crate) fn shared_receiver_process_compact<'a>(
    client: &BasisClient,
    bytes: &'a [u8],
) -> Vec<&'a [u8]> {
    const LONG_LENGTH: u8 = 0x80;
    const RAW_PACKET: u8 = 0x40;
    let mut forward = Vec::new();
    let mut observation_time = None;
    let mut pos = 1usize;
    while pos < bytes.len() {
        if bytes.len() - pos < 2 {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        let tag = bytes[pos];
        pos += 1;
        let raw = tag & RAW_PACKET != 0;
        if raw && tag & 0x3f != 0 {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        let len = if tag & LONG_LENGTH != 0 {
            if bytes.len() - pos < 2 {
                client
                    .hooks
                    .packet_diagnostics
                    .record(client.index, DropReason::InvalidMerged);
                return forward;
            }
            let len = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
            pos += 2;
            if len <= u8::MAX as usize {
                client
                    .hooks
                    .packet_diagnostics
                    .record(client.index, DropReason::InvalidMerged);
                return forward;
            }
            len
        } else {
            let len = bytes[pos] as usize;
            pos += 1;
            len
        };
        if len > bytes.len() - pos {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        let packet = &bytes[pos..pos + len];
        pos += len;
        if !raw {
            if let Some(diagnostics) = &client.hooks.voice_diagnostics {
                diagnostics.receive_with_time(tag & 0x3f, packet, &mut observation_time);
            }
            continue;
        }
        if len < 4
            || !matches!(
                PacketProperty::from_byte(packet[0]),
                Some(PacketProperty::Ack | PacketProperty::Channeled)
            )
        {
            client
                .hooks
                .packet_diagnostics
                .record(client.index, DropReason::InvalidMerged);
            return forward;
        }
        if shared_receiver_process_raw(client, packet) {
            forward.push(packet);
        }
    }
    forward
}

#[cfg(target_os = "linux")]
pub(crate) fn run_shared_epoll_receiver(
    registrations: std_mpsc::Receiver<SharedReceiveRegistration>,
    batches: mpsc::Sender<SharedReceiveBatch>,
    shutdown: Arc<AtomicBool>,
    profile_packet_mix: bool,
) {
    let mut packet_mix = [0u64; 32];
    let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if epoll_fd < 0 {
        warn!(
            "failed to create shared epoll receiver: {}",
            std::io::Error::last_os_error()
        );
        return;
    }

    let mut events = vec![unsafe { std::mem::zeroed::<libc::epoll_event>() }; 128];
    let mut buffer = vec![0u8; 65535];
    let mut registered = HashMap::<usize, (RawFd, Weak<BasisClient>)>::new();
    while !shutdown.load(Ordering::Relaxed) {
        while let Ok(registration) = registrations.try_recv() {
            let SharedReceiveRegistration { index, fd, client } = registration;
            let Some(live_client) = client.upgrade() else {
                continue;
            };
            if !live_client.transport.in_use.load(Ordering::Acquire)
                || live_client.transport.socket.as_raw_fd() != fd
            {
                continue;
            }
            if let Some((old_fd, old_client)) = registered.get(&index) {
                if *old_fd == fd && Weak::ptr_eq(old_client, &client) {
                    continue;
                }
                let mut old_event = libc::epoll_event {
                    events: libc::EPOLLIN as u32,
                    u64: ((index as u64) << 32) | (*old_fd as u32 as u64),
                };
                // Closing the old socket already removes its epoll registration.
                // Hold its incarnation while deleting so a reused descriptor stays intact.
                if let Some(_old_socket_owner) = old_client.upgrade() {
                    unsafe {
                        libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_DEL, *old_fd, &mut old_event);
                    }
                }
            }
            let mut event = libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: ((index as u64) << 32) | (fd as u32 as u64),
            };
            let rc = unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, fd, &mut event) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EEXIST) {
                    let rc =
                        unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_MOD, fd, &mut event) };
                    if rc != 0 {
                        warn!("failed to update client {index} fd {fd} with shared epoll receiver: {}", std::io::Error::last_os_error());
                        continue;
                    }
                } else {
                    warn!("failed to register client {index} fd {fd} with shared epoll receiver: {err}");
                    continue;
                }
            }
            registered.insert(index, (fd, client));
            // Until epoll owns this socket, the dedicated receiver must keep draining it.
            live_client
                .transport
                .shared_receive
                .store(true, Ordering::Release);
            live_client.stop_receive_loop();
        }

        let ready =
            unsafe { libc::epoll_wait(epoll_fd, events.as_mut_ptr(), events.len() as i32, 100) };
        if ready < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            warn!("shared epoll receiver wait failed: {err}");
            break;
        }

        let mut batch = Vec::with_capacity(ready as usize);
        let mut batch_data = Vec::with_capacity((ready as usize).saturating_mul(64));
        'ready_events: for event in events.iter().take(ready as usize) {
            let index = (event.u64 >> 32) as usize;
            let fd = event.u64 as u32 as RawFd;
            let Some((registered_fd, registered_client)) = registered.get(&index) else {
                continue;
            };
            if *registered_fd != fd {
                continue;
            }
            let Some(client) = registered_client.upgrade() else {
                continue;
            };
            if !client.transport.in_use.load(Ordering::Relaxed)
                || client.transport.socket.as_raw_fd() != fd
            {
                continue;
            }
            loop {
                let len = unsafe {
                    libc::recv(
                        fd,
                        buffer.as_mut_ptr().cast(),
                        buffer.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if len > 0 {
                    let len = len as usize;
                    let property = buffer[0] & 0x1f;
                    if profile_packet_mix {
                        packet_mix[property as usize] += 1;
                    }

                    // Forward only raw packets that change client state. Bulk compact
                    // avatar entries never allocate/copy into the Tokio handoff.
                    let control = match property {
                        p if p == PacketProperty::Unreliable as u8 && len >= 2 => {
                            if let Some(diagnostics) = &client.hooks.voice_diagnostics {
                                if matches!(
                                    buffer[1],
                                    basis_protocol::channels::VOICE
                                        | basis_protocol::channels::VOICE_LARGE
                                        | basis_protocol::channels::SHOUT_VOICE
                                ) {
                                    diagnostics.receive(buffer[1], &buffer[2..len]);
                                    continue;
                                }
                            }
                            None
                        }
                        p if p == PacketProperty::Merged as u8 => {
                            Some(shared_receiver_process_merged(&client, fd, &buffer[..len]))
                        }
                        p if p == PacketProperty::CompactMerged as u8 => {
                            Some(shared_receiver_process_compact(&client, &buffer[..len]))
                        }
                        p if p == PacketProperty::Channeled as u8 => {
                            Some(if shared_receiver_process_raw(&client, &buffer[..len]) {
                                vec![&buffer[..len]]
                            } else {
                                Vec::new()
                            })
                        }
                        _ => None,
                    };
                    if let Some(control) = control {
                        let mut flushed = false;
                        for packet in control {
                            let offset = batch_data.len();
                            batch_data.extend_from_slice(packet);
                            batch.push(SharedReceivePacket {
                                index,
                                fd,
                                client: Arc::downgrade(&client),
                                offset,
                                len: packet.len(),
                            });
                            if batch.len() >= SHARED_RECEIVE_BATCH_MAX_PACKETS
                                || batch_data.len() >= SHARED_RECEIVE_BATCH_MAX_BYTES
                            {
                                flushed = true;
                                let full = SharedReceiveBatch {
                                    data: std::mem::take(&mut batch_data),
                                    packets: std::mem::take(&mut batch),
                                };
                                if !enqueue_shared_receive_batch(&batches, full) {
                                    unsafe { libc::close(epoll_fd) };
                                    return;
                                }
                            }
                        }
                        // Finish this datagram, then give the other ready sockets a turn.
                        if flushed {
                            break 'ready_events;
                        }
                        continue;
                    }
                    match property {
                        p if p == PacketProperty::Ping as u8 => {
                            if len >= 3 {
                                let sequence = u16::from_le_bytes([buffer[1], buffer[2]]);
                                shared_receiver_send_pong(&client, fd, buffer[0], sequence);
                            } else {
                                client.record_unparsed_packet(&buffer[..len]);
                            }
                            continue;
                        }
                        p if p == PacketProperty::MtuCheck as u8 => {
                            shared_receiver_send_mtu_ok(&client, fd, &mut buffer[..len]);
                            continue;
                        }
                        p if p == PacketProperty::Pong as u8
                            || p == PacketProperty::MtuOk as u8 =>
                        {
                            if property == PacketProperty::Pong as u8 && len < 11 {
                                client.record_unparsed_packet(&buffer[..len]);
                            }
                            continue;
                        }
                        _ => {}
                    }

                    let offset = batch_data.len();
                    batch_data.extend_from_slice(&buffer[..len]);
                    batch.push(SharedReceivePacket {
                        index,
                        fd,
                        client: Arc::downgrade(&client),
                        offset,
                        len,
                    });
                    if batch.len() >= SHARED_RECEIVE_BATCH_MAX_PACKETS
                        || batch_data.len() >= SHARED_RECEIVE_BATCH_MAX_BYTES
                    {
                        break 'ready_events;
                    }
                    continue;
                }
                if len == 0 {
                    client.record_unparsed_packet(&[]);
                    break;
                }
                let err = std::io::Error::last_os_error();
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) {
                    break;
                }
                break;
            }
        }
        if !batch.is_empty()
            && !enqueue_shared_receive_batch(
                &batches,
                SharedReceiveBatch {
                    data: batch_data,
                    packets: batch,
                },
            )
        {
            unsafe { libc::close(epoll_fd) };
            return;
        }
    }

    if profile_packet_mix {
        let names = [
            "Unreliable",
            "Channeled",
            "Ack",
            "Ping",
            "Pong",
            "ConnectRequest",
            "ConnectAccept",
            "Disconnect",
            "UnconnectedMessage",
            "MtuCheck",
            "MtuOk",
            "Broadcast",
            "Merged",
            "ShutdownOk",
            "PeerNotFound",
            "InvalidProtocol",
            "NatMessage",
            "Empty",
            "CompactMerged",
        ];
        for (property, count) in packet_mix.iter().copied().enumerate() {
            if count != 0 {
                let name = names.get(property).copied().unwrap_or("Unknown");
                info!(
                    "shared receive packet mix property={}({}) count={}",
                    property, name, count
                );
            }
        }
    }
    unsafe { libc::close(epoll_fd) };
}

#[cfg(target_os = "linux")]
pub(crate) async fn shared_receive_loop(
    clients: ManagedClients,
    shutdown: Shutdown,
    options: ReceiveOptions,
) {
    let worker_count = options.workers;
    let (batch_tx, batch_rx) = mpsc::channel::<SharedReceiveBatch>(SHARED_RECEIVE_BATCH_CAPACITY);
    let mut registration_txs = Vec::with_capacity(worker_count);
    for worker in 0..worker_count {
        let (registration_tx, registration_rx) = std_mpsc::channel::<SharedReceiveRegistration>();
        let worker_batch_tx = batch_tx.clone();
        let thread_shutdown = shutdown.flag().clone();
        if let Err(err) = std::thread::Builder::new()
            .name(format!("basis-shared-rx-{worker}"))
            .spawn(move || {
                run_shared_epoll_receiver(
                    registration_rx,
                    worker_batch_tx,
                    thread_shutdown,
                    options.profile_packet_mix,
                )
            })
        {
            warn!(
                worker,
                "failed to start shared epoll receiver thread: {err}"
            );
            break;
        }
        registration_txs.push(registration_tx);
    }
    drop(batch_tx);
    if registration_txs.is_empty() {
        return;
    }

    coordinate_shared_receive(clients, shutdown, registration_txs, batch_rx).await;
}

#[cfg(target_os = "linux")]
async fn coordinate_shared_receive(
    clients: ManagedClients,
    shutdown: Shutdown,
    registration_txs: Vec<std_mpsc::Sender<SharedReceiveRegistration>>,
    mut batch_rx: mpsc::Receiver<SharedReceiveBatch>,
) {
    let worker_count = registration_txs.len();
    let cancelled = shutdown.cancelled();
    tokio::pin!(cancelled);
    let mut refresh = time::interval(Duration::from_millis(250));
    refresh.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut snapshot = clients.lock().await.clone();
    let mut registered_fds = vec![-1; snapshot.len()];
    let mut registered_clients = (0..snapshot.len()).map(|_| Weak::new()).collect::<Vec<_>>();

    loop {
        tokio::select! {
            _ = &mut cancelled => break,
            _ = refresh.tick() => {
                if shutdown.is_requested() {
                    break;
                }
                snapshot = clients.lock().await.clone();
                if registered_fds.len() < snapshot.len() {
                    registered_fds.resize(snapshot.len(), -1);
                    registered_clients.resize(snapshot.len(), Weak::new());
                }
                for (index, client) in snapshot.iter().enumerate() {
                    if client.receive_policy() == crate::net::ReceivePolicy::Dedicated
                        || !client.transport.in_use.load(Ordering::Relaxed)
                        || !client.transport.shared_receive_eligible.load(Ordering::Acquire)
                    {
                        continue;
                    }
                    let fd = client.transport.socket.as_raw_fd();
                    let client_weak = Arc::downgrade(client);
                    if shared_receive_registration_matches(
                        registered_fds[index],
                        fd,
                        &registered_clients[index],
                        client,
                    ) {
                        continue;
                    }
                    if registration_txs[index % worker_count]
                        .send(SharedReceiveRegistration {
                            index,
                            fd,
                            client: client_weak.clone(),
                        })
                    .is_err()
                    {
                        return;
                    }
                    registered_fds[index] = fd;
                    registered_clients[index] = client_weak;
                }
            }
            maybe_batch = batch_rx.recv() => {
                let Some(batch) = maybe_batch else { break; };
                for packet in batch.packets {
                    let Some(client) = snapshot.get(packet.index) else { continue; };
                    if client.transport.socket.as_raw_fd() != packet.fd
                        || !Weak::ptr_eq(&packet.client, &Arc::downgrade(client))
                        || !client.transport.in_use.load(Ordering::Relaxed)
                    {
                        continue;
                    }
                    let end = packet.offset.saturating_add(packet.len);
                    let Some(bytes) = batch.data.get(packet.offset..end) else { continue; };
                    if let Err(err) = client.handle_packet(bytes).await {
                        debug!("client {} shared receive packet failed: {err}", packet.index);
                    }
                }
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod shared_handoff_tests {
    use super::*;
    use basis_protocol::channels;
    use basis_transport::DeliveryMethod;
    use tokio::net::UdpSocket;
    use tokio::sync::Mutex;

    #[tokio::test]
    async fn dedicated_receive_serves_until_shared_registration_finishes() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        let observer = crate::tests::test_client(0, addr).await;
        let client = crate::tests::test_client(1, addr).await;
        client
            .transport
            .shared_receive_eligible
            .store(true, Ordering::Release);
        let dedicated = tokio::spawn(Arc::clone(&client).receive_loop());
        let clients = Arc::new(Mutex::new(vec![observer, Arc::clone(&client)]));
        let shutdown = Shutdown::new();
        let (requests, registrations) = std_mpsc::channel();
        let (send_batch, batches) = mpsc::channel(1);
        let maintenance = tokio::spawn(shared_maintenance_loop(
            clients.clone(),
            Arc::new(Notify::new()),
            shutdown.clone(),
        ));
        let coordinator = tokio::spawn(coordinate_shared_receive(
            clients,
            shutdown.clone(),
            vec![requests],
            batches,
        ));
        // Hold the first registration outside the epoll worker, exactly as when it is
        // waiting for its previous epoll_wait to finish.
        let (request, registrations) = tokio::task::spawn_blocking(move || {
            let request = registrations.recv_timeout(Duration::from_secs(2)).unwrap();
            (request, registrations)
        })
        .await
        .unwrap();
        let socket_addr = client.transport.socket.local_addr().unwrap();
        let destination = ("127.0.0.1", socket_addr.port());
        async fn verify_ack(server: &UdpSocket, destination: (&str, u16), sequence: u8) {
            let channel = DeliveryMethod::channel_id(
                channels::CREATE_REMOTE_PLAYER,
                DeliveryMethod::ReliableOrdered,
            );
            let frame = [PacketProperty::Channeled as u8, sequence, 0, channel, 0];
            server.send_to(&frame, destination).await.unwrap();
            time::timeout(Duration::from_secs(2), async {
                let mut packet = [0u8; 64];
                loop {
                    let n = server.recv(&mut packet).await.unwrap();
                    if PacketProperty::from_byte(packet[0]) == Some(PacketProperty::Ack) {
                        assert_eq!(&packet[..4], &[PacketProperty::Ack as u8, 0, 0, channel]);
                        assert_eq!(n, 4 + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2);
                        // Sequence one must preserve the bit recorded by the dedicated receiver.
                        assert_eq!(packet[4], (1 << (sequence + 1)) - 1);
                        break;
                    }
                }
            })
            .await
            .expect("no receiver acknowledged the reliable frame");
        }
        verify_ack(&server, destination, 0).await;
        assert!(!client.transport.shared_receive.load(Ordering::Acquire));
        let (submit, queued) = std_mpsc::channel();
        submit.send(request).unwrap();
        drop(registrations);
        let thread_shutdown = shutdown.flag().clone();
        let worker = tokio::task::spawn_blocking(move || {
            run_shared_epoll_receiver(queued, send_batch, thread_shutdown, false)
        });
        time::timeout(Duration::from_secs(2), dedicated)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(client.transport.shared_receive.load(Ordering::Acquire));
        verify_ack(&server, destination, 1).await;
        shutdown.request();
        worker.await.unwrap();
        coordinator.await.unwrap();
        maintenance.await.unwrap();
    }

    #[tokio::test]
    async fn merged_control_survives_batch_boundary() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = crate::tests::test_client(1, server.local_addr().unwrap()).await;
        let dest = (
            "127.0.0.1",
            client.transport.socket.local_addr().unwrap().port(),
        );
        let channel =
            DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
        let count = SHARED_RECEIVE_BATCH_MAX_PACKETS + 21;
        let seq: Vec<_> = (0..count as u16).collect();
        for chunk in seq.chunks(95) {
            let mut packet = vec![PacketProperty::Merged as u8];
            for id in chunk {
                packet.extend_from_slice(&[5, 0, PacketProperty::Channeled as u8]);
                packet.extend_from_slice(&id.to_le_bytes());
                packet.extend_from_slice(&[channel, 0]);
            }
            server.send_to(&packet, dest).await.unwrap();
        }
        let (submit, requests) = std_mpsc::channel();
        submit
            .send(SharedReceiveRegistration {
                index: 1,
                fd: client.transport.socket.as_raw_fd(),
                client: Arc::downgrade(&client),
            })
            .unwrap();
        let (send, mut batches) = mpsc::channel(2);
        let shutdown = Shutdown::new();
        let end = shutdown.flag().clone();
        let worker = tokio::task::spawn_blocking(move || {
            run_shared_epoll_receiver(requests, send, end, false)
        });
        let mut got = Vec::new();
        let result = time::timeout(Duration::from_secs(2), async {
            while got.len() < count {
                let batch = batches.recv().await.unwrap();
                assert!(batch.packets.len() <= SHARED_RECEIVE_BATCH_MAX_PACKETS);
                for packet in batch.packets {
                    let i = packet.offset;
                    got.push(u16::from_le_bytes([batch.data[i + 1], batch.data[i + 2]]));
                }
            }
        })
        .await;
        shutdown.request();
        drop(batches);
        worker.await.unwrap();
        result.unwrap();
        assert_eq!(got, seq);
    }

    #[tokio::test]
    async fn full_bounded_handoff_preserves_reliable_and_terminal_packets() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = crate::tests::test_client(1, server.local_addr().unwrap()).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let channel =
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
        let packet = [PacketProperty::Channeled as u8, 0, 0, channel];
        let make_batch = |bytes: &[u8]| SharedReceiveBatch {
            data: bytes.to_vec(),
            packets: vec![SharedReceivePacket {
                index: client.index,
                fd: client.transport.socket.as_raw_fd(),
                client: Arc::downgrade(&client),
                offset: 0,
                len: bytes.len(),
            }],
        };
        assert!(enqueue_shared_receive_batch(&sender, make_batch(&packet)));
        let reliable_sender = sender.clone();
        let second = [PacketProperty::Channeled as u8, 1, 0, channel];
        let reliable_batch = make_batch(&second);
        let send = tokio::task::spawn_blocking(move || {
            enqueue_shared_receive_batch(&reliable_sender, reliable_batch)
        });
        assert_eq!(receiver.recv().await.unwrap().data, packet);
        assert!(send.await.unwrap());
        assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
        let disconnect = [PacketProperty::Disconnect as u8];
        let control_sender = sender.clone();
        let control_batch = make_batch(&disconnect);
        let control_send = tokio::task::spawn_blocking(move || {
            enqueue_shared_receive_batch(&control_sender, control_batch)
        });
        assert_eq!(receiver.recv().await.unwrap().data, second);
        assert!(control_send.await.unwrap());
        assert_eq!(receiver.recv().await.unwrap().data, disconnect);
        assert_eq!(client.hooks.packet_diagnostics.snapshot()[5], 0);
    }

    #[tokio::test]
    async fn terminal_control_wait_returns_when_shutdown_closes_the_handoff() {
        let (sender, receiver) = mpsc::channel(1);
        let data = [PacketProperty::Channeled as u8];
        let make_batch = |bytes: &[u8]| SharedReceiveBatch {
            data: bytes.to_vec(),
            packets: vec![SharedReceivePacket {
                index: 0,
                fd: -1,
                client: Weak::new(),
                offset: 0,
                len: bytes.len(),
            }],
        };
        assert!(enqueue_shared_receive_batch(&sender, make_batch(&data)));

        let terminal = [PacketProperty::Disconnect as u8];
        let control_sender = sender.clone();
        let control_batch = make_batch(&terminal);
        let control_send = tokio::task::spawn_blocking(move || {
            enqueue_shared_receive_batch(&control_sender, control_batch)
        });
        drop(receiver);
        assert!(!control_send.await.unwrap());
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn shared_receive_loop(
    _clients: ManagedClients,
    _shutdown: Shutdown,
    _options: ReceiveOptions,
) {
}

pub(crate) fn ping_bucket_matches(slot: usize, tick: usize) -> bool {
    slot % PING_INTERVAL_TICKS == tick % PING_INTERVAL_TICKS
}

pub(crate) async fn shared_maintenance_loop(
    clients: ManagedClients,
    maintenance_refresh: Arc<Notify>,
    shutdown: Shutdown,
) {
    let mut ticker = time::interval(ACK_FLUSH_INTERVAL);
    ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut snapshot = clients.lock().await.clone();
    let mut tick_count = 0usize;
    let cancelled = shutdown.cancelled();
    tokio::pin!(cancelled);

    loop {
        let ticked = tokio::select! {
            _ = &mut cancelled => break,
            _ = ticker.tick() => true,
            _ = maintenance_refresh.notified() => {
                if shutdown.is_requested() {
                    break;
                }
                snapshot = clients.lock().await.clone();
                false
            }
        };
        if !ticked {
            continue;
        }
        if shutdown.is_requested() {
            break;
        }

        tick_count = tick_count.wrapping_add(1);
        if tick_count.is_multiple_of(SHARED_SNAPSHOT_REFRESH_TICKS) {
            snapshot = clients.lock().await.clone();
        }

        // The ACK flush lives here, not only in the per-client `maintenance_loop`, because this
        // is the path that actually runs: shared maintenance is on by default, so the per-client
        // loop is never spawned. Ticking at LiteNetLib's update rate is what bounds how long a
        // received packet waits to be acknowledged, and the sender's window only refills as fast
        // as we acknowledge -- a slower cadence throttles throughput rather than batching it.
        let resend_due = tick_count.is_multiple_of(RESEND_INTERVAL_TICKS);
        for client in &snapshot {
            if !client.transport.in_use.load(Ordering::Relaxed) {
                continue;
            }
            if client.transport.ack_pending.swap(false, Ordering::Relaxed) {
                let _ = client.flush_acks().await;
            }
            if resend_due
                && client
                    .transport
                    .pending_reliable_active
                    .load(Ordering::Relaxed)
            {
                let _ = client.resend_reliable().await;
            }
        }

        // Both loops now tick at ACK_FLUSH_INTERVAL, so PING_INTERVAL_TICKS means the same ~1.5 s
        // period in each and pings stay spread across clients by slot.
        let ping_bucket = tick_count % PING_INTERVAL_TICKS;
        for (slot, client) in snapshot.iter().enumerate() {
            if !ping_bucket_matches(slot, ping_bucket) {
                continue;
            }
            if client.transport.in_use.load(Ordering::Relaxed)
                && client.transport.connected.load(Ordering::Relaxed)
            {
                let _ = client.send_ping().await;
            }
        }
    }
}
