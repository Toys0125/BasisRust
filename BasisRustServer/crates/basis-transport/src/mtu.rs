//! Fixed payload limits and probe negotiation for each connection.
use crate::fragment::{MAX_INCOMING_FRAGMENT_PARTS, MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES};
use crate::wire::{
    DeliveryMethod, PacketProperty, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_MTU_STEPS,
};
use crate::{wire, PeerId, Result, TransportError, TransportHandle};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

pub(crate) const MTU_PROBE_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) const MAX_MTU_PROBE_ATTEMPTS: u8 = 4;

#[derive(Debug)]
pub(crate) struct MtuProbeState {
    pub(crate) next_step: usize,
    pub(crate) attempts: u8,
    pub(crate) next_at: Instant,
    pub(crate) pending: Option<(usize, u64)>,
}

impl MtuProbeState {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            next_step: 1,
            attempts: 0,
            next_at: now + MTU_PROBE_INTERVAL,
            pending: None,
        }
    }

    pub(crate) fn next_packet(&mut self, now: Instant, connection_number: u8) -> Option<Vec<u8>> {
        if now < self.next_at || self.next_step >= LITENETLIB_MTU_STEPS.len() {
            return None;
        }
        if self.attempts >= MAX_MTU_PROBE_ATTEMPTS {
            self.next_step = LITENETLIB_MTU_STEPS.len();
            self.pending = None;
            return None;
        }
        let mtu = LITENETLIB_MTU_STEPS[self.next_step];
        let token = rand::random::<u64>();
        self.attempts += 1;
        self.next_at = now + MTU_PROBE_INTERVAL;
        self.pending = Some((mtu, token));
        let mut packet = vec![0; mtu];
        packet[0] = PacketProperty::MtuCheck as u8 | (connection_number << 5);
        packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet[5..13].copy_from_slice(&token.to_le_bytes());
        packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
        Some(packet)
    }

    pub(crate) fn accept_response(&mut self, bytes: &[u8], connection_number: u8) -> Option<usize> {
        let (mtu, token) = self.pending?;
        if bytes.len() != mtu
            || !wire::valid_mtu_packet(bytes, connection_number, PacketProperty::MtuOk)
            || bytes[5..13] != token.to_le_bytes()
        {
            return None;
        }
        self.pending = None;
        self.next_step += 1;
        self.attempts = 0;
        self.next_at = Instant::now() + MTU_PROBE_INTERVAL;
        Some(mtu)
    }
}

pub(crate) fn try_send_mtu_probe(
    state: &mut MtuProbeState,
    now: Instant,
    connection_number: u8,
    mut send: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<()> {
    let previous_pending = state.pending;
    let Some(packet) = state.next_packet(now, connection_number) else {
        return Ok(());
    };
    match send(&packet) {
        Ok(true) => Ok(()),
        result => {
            // No new token was sent. Keep any earlier in-flight probe valid, and retry this
            // step after the usual interval without spending an attempt.
            state.attempts -= 1;
            state.pending = previous_pending;
            result.map(|_| ())
        }
    }
}

pub(crate) async fn send_mtu_ok(
    handle: &TransportHandle,
    remote_addr: SocketAddr,
    mtu_check_packet: &[u8],
) -> Result<()> {
    if mtu_check_packet.is_empty() {
        return Ok(());
    }
    let mut packet = mtu_check_packet.to_vec();
    packet[0] = (packet[0] & 0xe0) | PacketProperty::MtuOk as u8;
    handle.send_control_reply(&packet, remote_addr).await
}

#[inline]
pub(crate) fn is_valid_mtu_check(bytes: &[u8], connection_number: u8) -> bool {
    LITENETLIB_MTU_STEPS.contains(&bytes.len())
        && wire::validate_mtu_probe(bytes, connection_number)
}

impl TransportHandle {
    /// Configured or negotiated outbound datagram size for this peer.
    pub fn peer_mtu(&self, peer: PeerId) -> usize {
        self.peers
            .get(&peer)
            .map(|state| state.control.confirmed_mtu.load(Ordering::Relaxed))
            .unwrap_or(self.initial_mtu)
    }

    /// Maximum unreliable payload accepted under a fixed MTU override.
    pub fn fixed_unreliable_payload_limit(&self) -> Option<usize> {
        self.fixed_mtu.then(|| self.initial_mtu.saturating_sub(2))
    }

    pub(crate) fn validate_fixed_mtu(
        &self,
        delivery: DeliveryMethod,
        payload_len: usize,
    ) -> Result<()> {
        let header = match delivery {
            DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered => {
                let fixed_limit = self
                    .initial_mtu
                    .saturating_sub(LITENETLIB_FRAGMENTED_HEADER_SIZE)
                    .saturating_mul(MAX_INCOMING_FRAGMENT_PARTS);
                let max_payload = if self.fixed_mtu {
                    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES.min(fixed_limit)
                } else {
                    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES
                };
                if payload_len > max_payload {
                    return Err(TransportError::PacketTooLarge);
                }
                return Ok(());
            }
            DeliveryMethod::Unreliable => 2,
            DeliveryMethod::Sequenced | DeliveryMethod::ReliableSequenced => {
                LITENETLIB_CHANNELED_HEADER_SIZE
            }
        };
        if !self.fixed_mtu {
            return Ok(());
        }
        if payload_len > self.initial_mtu - header {
            return Err(TransportError::PacketTooLarge);
        }
        Ok(())
    }
}
