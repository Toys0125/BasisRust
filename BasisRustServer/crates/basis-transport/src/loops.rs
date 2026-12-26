//! Receive workers and timeout scanning. Shutdown must also release idle workers.
use crate::receive::process_packet_in_place;
#[cfg(target_os = "linux")]
use crate::receive::{dispatch_async_datagram, try_dispatch_sync_datagram};
use crate::{DisconnectReason, PeerId, PeerSession, ServerEvent, TransportHandle};
use std::sync::atomic::Ordering;
#[cfg(target_os = "linux")]
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
#[cfg(target_os = "linux")]
use tokio::sync::Notify;
use tokio::time;
use tracing::warn;

const TIMEOUT_SCAN_BUDGET: u32 = 2048;

// Runtime teardown cancels this task and drops the sender. Register the
// notification before spawning so even shutdown before the first poll is seen.
#[cfg(target_os = "linux")]
pub(crate) fn spawn_receiver_sentinel(
    shutdown: Arc<Notify>,
    mut drop_tx: tokio::sync::oneshot::Sender<()>,
) {
    let stopping = shutdown.notified_owned();
    tokio::spawn(async move {
        tokio::select! {
            _ = stopping => {}
            _ = drop_tx.closed() => {}
        }
    });
}

#[cfg(target_os = "linux")]
pub(crate) fn blocking_read_thread(
    handle: TransportHandle,
    tx: mpsc::Sender<ServerEvent>,
    raw_socket: Arc<std::net::UdpSocket>,
    rt_handle: tokio::runtime::Handle,
    mut drop_rx: tokio::sync::oneshot::Receiver<()>,
) {
    let mut buf = vec![0u8; 64 * 1024];
    while !handle.shutdown.load(Ordering::Relaxed) {
        let received = raw_socket.recv_from(&mut buf);
        // A busy socket may never time out. Check for runtime teardown before
        // dispatching a packet that arrived while the thread was blocked.
        if !matches!(
            drop_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ) {
            break;
        }
        match received {
            Ok((len, remote_addr)) => {
                handle.record_raw_received(len);
                let bytes = &mut buf[..len];
                let result = match try_dispatch_sync_datagram(&handle, &tx, remote_addr, bytes) {
                    Ok(false) => rt_handle.block_on(dispatch_async_datagram(
                        &handle,
                        &tx,
                        remote_addr,
                        bytes,
                    )),
                    Ok(true) => Ok(()),
                    Err(err) => Err(err),
                };
                if let Err(err) = result {
                    warn!("transport packet processing failed: {err}");
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) => {}
            Err(err) => {
                cold_recv_error(&tx, err);
            }
        }
    }
}

pub(crate) async fn read_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let Some(socket) = handle.socket.as_ref() else {
        return;
    };
    const MAX_RECV_BURST: usize = 32;
    let mut buf = vec![0u8; 64 * 1024];
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        let ready = tokio::select! {
            _ = &mut stopping => break,
            ready = socket.readable() => ready,
        };
        if let Err(err) = ready {
            cold_recv_error(&tx, err);
            continue;
        }
        for _ in 0..MAX_RECV_BURST {
            if handle.shutdown.load(Ordering::Relaxed) {
                break;
            }
            match socket.try_recv_from(&mut buf) {
                Ok((len, remote_addr)) => {
                    handle.record_raw_received(len);
                    if let Err(err) =
                        process_packet_in_place(&handle, &tx, remote_addr, &mut buf[..len]).await
                    {
                        warn!("transport packet processing failed: {err}");
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(err) => {
                    cold_recv_error(&tx, err);
                    break;
                }
            }
        }
    }
}

/// Socket receive errors are rare next to per-datagram work; ICMP-driven ConnectionReset
/// storms still skip the network-error event, matching the historical loop behavior.
#[cold]
fn cold_recv_error(tx: &mpsc::Sender<ServerEvent>, err: std::io::Error) {
    if err.kind() == std::io::ErrorKind::ConnectionReset {
        return;
    }
    // A diagnostic must never pin every UDP receive worker behind the
    // application event channel. Network errors are best-effort events.
    let _ = tx.try_send(ServerEvent::NetworkError(err.to_string()));
}

pub(crate) async fn timeout_loop(handle: TransportHandle, tx: mpsc::Sender<ServerEvent>) {
    let mut tick = time::interval(Duration::from_millis(200).min(handle.disconnect_timeout));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut cursor = 0u32;
    let stopping = handle.shutdown_notify.notified();
    tokio::pin!(stopping);
    while !handle.shutdown.load(Ordering::Relaxed) {
        tokio::select! {
            _ = &mut stopping => break,
            _ = tick.tick() => {}
        }
        if handle.shutdown.load(Ordering::Relaxed) {
            break;
        }
        let now = Instant::now();
        handle
            .pending_requests
            .lock()
            .retain(|_, request| request.expires_at > now);
        handle.pre_auth_limiter.lock().cleanup(now);
        let end = handle.timeout_scan_end.load(Ordering::Relaxed) as u32;
        for _ in 0..TIMEOUT_SCAN_BUDGET.min(end) {
            let peer_id = cursor as PeerId;
            cursor += 1;
            if cursor == end {
                cursor = 0;
            }
            // Clone only expired sessions. Retirement rechecks both the incarnation
            // and its last activity after reserving capacity.
            let expired = handle.peers.get(&peer_id).and_then(|peer| {
                let idle = now.saturating_duration_since(*peer.control.last_seen.lock());
                (idle > handle.disconnect_timeout).then(|| PeerSession {
                    peer: peer_id,
                    state: peer.clone(),
                })
            });
            if let Some(session) = expired {
                if handle
                    .retire_with_event(&tx, &session, DisconnectReason::Timeout)
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}
