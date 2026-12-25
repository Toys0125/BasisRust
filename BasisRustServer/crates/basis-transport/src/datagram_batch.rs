//! Send equal-size consecutive UDP datagrams for one peer with Linux UDP segmentation.
//! Each segment remains an ordinary, independently decodable transport datagram.
use super::{Result, TransportHandle};
use std::net::SocketAddr;

pub(super) struct DatagramBatch<'a> {
    handle: &'a TransportHandle,
    addr: SocketAddr,
    sent: usize,
    #[cfg(target_os = "linux")]
    segments: Option<Segments>,
}

#[cfg(target_os = "linux")]
struct Segments {
    bytes: Vec<u8>,
    size: usize,
    count: usize,
}

#[cfg(target_os = "linux")]
fn send_group_with_fallback(
    bytes: &[u8],
    size: usize,
    count: usize,
    send_segmented: impl FnOnce() -> bool,
    mut send_individual: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<(usize, bool)> {
    if count > 1 && send_segmented() {
        return Ok((count, true));
    }
    let mut sent = 0;
    for packet in bytes.chunks(size) {
        sent += usize::from(send_individual(packet)?);
    }
    Ok((sent, false))
}

impl<'a> DatagramBatch<'a> {
    pub(super) fn new(handle: &'a TransportHandle, addr: SocketAddr, packet_count: usize) -> Self {
        #[cfg(not(target_os = "linux"))]
        let _ = packet_count;
        #[cfg(target_os = "linux")]
        let enabled = packet_count >= 16 && handle.synchronous_sender.is_some();
        #[cfg(all(test, target_os = "linux"))]
        let enabled = enabled && !handle.hooks.blocked_send_addrs.read().contains(&addr);
        Self {
            handle,
            addr,
            sent: 0,
            #[cfg(target_os = "linux")]
            segments: enabled.then(|| Segments {
                bytes: Vec::new(),
                size: 0,
                count: 0,
            }),
        }
    }

    pub(super) fn push(&mut self, packet: &[u8]) -> Result<()> {
        #[cfg(target_os = "linux")]
        if let Some(group) = &mut self.segments {
            if group.count != 0
                && (packet.len() > group.size
                    || group.bytes.len() + packet.len() > 65507
                    || group.count == 32)
            {
                self.flush()?;
            }
            let group = self.segments.as_mut().unwrap();
            if group.count == 0 {
                group.size = packet.len();
            }
            group.bytes.extend_from_slice(packet);
            group.count += 1;
            if packet.len() < group.size {
                self.flush()?;
            }
            return Ok(());
        }
        self.sent += usize::from(
            self.handle
                .try_send_non_reliable_raw_to(packet, self.addr)?,
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn flush(&mut self) -> Result<()> {
        use nix::sys::socket::{sendmsg, ControlMessage, MsgFlags, SockaddrStorage};
        use std::{io::IoSlice, os::fd::AsRawFd, sync::atomic::Ordering};

        let Some(group) = &mut self.segments else {
            return Ok(());
        };
        if group.count == 0 {
            return Ok(());
        }
        let size = group.size as u16;
        let addr = SockaddrStorage::from(self.addr);
        let socket = self.handle.synchronous_sender.as_ref().unwrap();
        let (sent, sent_group) = send_group_with_fallback(
            &group.bytes,
            group.size,
            group.count,
            || {
                sendmsg(
                    socket.as_raw_fd(),
                    &[IoSlice::new(&group.bytes)],
                    &[ControlMessage::UdpGsoSegments(&size)],
                    MsgFlags::MSG_DONTWAIT,
                    Some(&addr),
                )
                .is_ok()
            },
            |packet| self.handle.try_send_non_reliable_raw_to(packet, self.addr),
        )?;
        self.sent += sent;
        if sent_group && self.handle.statistics_enabled() {
            self.handle
                .stats
                .raw_packets_sent
                .fetch_add(sent as u64, Ordering::Relaxed);
            self.handle
                .stats
                .raw_bytes_sent
                .fetch_add(group.bytes.len() as u64, Ordering::Relaxed);
        }
        group.bytes.clear();
        group.count = 0;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<usize> {
        #[cfg(target_os = "linux")]
        {
            let mut batch = self;
            batch.flush()?;
            Ok(batch.sent)
        }
        #[cfg(not(target_os = "linux"))]
        Ok(self.sent)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use tokio::{
        net::UdpSocket,
        time::{timeout, Duration},
    };

    #[test]
    fn segmented_success_and_fallback_partial_progress_are_independent() {
        let bytes = [1, 1, 2, 2, 3, 3];
        let gso_calls = std::cell::Cell::new(0);
        let individual_calls = std::cell::Cell::new(0);
        let (sent, used_gso) = send_group_with_fallback(
            &bytes,
            2,
            3,
            || {
                gso_calls.set(gso_calls.get() + 1);
                true
            },
            |_| {
                individual_calls.set(individual_calls.get() + 1);
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!((sent, used_gso), (3, true));
        assert_eq!(gso_calls.get(), 1);
        assert_eq!(individual_calls.get(), 0);

        let gso_calls = std::cell::Cell::new(0);
        let attempted = std::cell::RefCell::new(Vec::new());
        let mut outcomes = [true, false, true].into_iter(); // false models WouldBlock.
        let (sent, used_gso) = send_group_with_fallback(
            &bytes,
            2,
            3,
            || {
                gso_calls.set(gso_calls.get() + 1);
                false
            },
            |packet| {
                attempted.borrow_mut().push(packet[0]);
                Ok(outcomes.next().unwrap())
            },
        )
        .unwrap();
        assert_eq!((sent, used_gso), (2, false));
        assert_eq!(gso_calls.get(), 1);
        assert_eq!(*attempted.borrow(), [1, 2, 3]);
    }

    #[tokio::test]
    async fn segmented_sends_keep_boundaries_order_and_blocked_send_counts() {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let (handle, _) = TransportHandle::bind(addr).await.unwrap();
        let handle = handle.dedicated_unreliable_sender().unwrap();
        let receiver = UdpSocket::bind(addr).await.unwrap();
        let target = receiver.local_addr().unwrap();
        let lengths = [100, 100, 90, 121, 121, 100, 70, 60, 90];
        let mut batch = DatagramBatch::new(&handle, target, 32);
        for (index, len) in lengths.iter().enumerate() {
            batch.push(&vec![index as u8; *len]).unwrap();
        }
        assert_eq!(batch.finish().unwrap(), lengths.len());
        let mut buffer = [0; 256];
        for (index, len) in lengths.iter().enumerate() {
            let received = timeout(Duration::from_secs(1), receiver.recv(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(received, *len);
            assert!(buffer[..received].iter().all(|byte| *byte == index as u8));
        }
        handle.hooks.blocked_send_addrs.write().insert(target);
        let mut batch = DatagramBatch::new(&handle, target, 32);
        for _ in 0..4 {
            batch.push(&[0; 64]).unwrap();
        }
        assert_eq!(batch.finish().unwrap(), 0);
    }
}
