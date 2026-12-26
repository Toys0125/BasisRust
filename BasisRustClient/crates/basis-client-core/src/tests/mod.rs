//! Common fixtures used by the client domain tests and module-local tests.

mod auth;
mod avatar;
mod config;
mod observer;
mod population;
mod profiles;
mod protocol;
mod receiver;
mod reliable_receive;
mod reliable_send;
#[cfg(target_os = "linux")]
mod shared_receive;
mod simulation;
mod voice;

use crate::client::BasisClient;
use crate::config::Config;
use crate::net::{any_local_addr, bind_udp_socket};
use basis_protocol::channels;
use chacha20poly1305::aead::{AeadInPlace, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Nonce, Tag};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub(super) async fn test_client(index: usize, server_addr: SocketAddr) -> Arc<BasisClient> {
    test_client_with_voice_diagnostics(index, server_addr, false).await
}

async fn test_client_with_voice_diagnostics(
    index: usize,
    server_addr: SocketAddr,
    enable_voice_diagnostics: bool,
) -> Arc<BasisClient> {
    let socket = bind_udp_socket(any_local_addr(server_addr)).unwrap();
    socket.connect(server_addr).await.unwrap();
    let mut config = Config::default();
    config.client_settings.voice_window =
        enable_voice_diagnostics.then(|| Arc::new(AtomicBool::new(true)));
    let client = BasisClient::new(
        index,
        &config,
        socket,
        server_addr,
        0,
        [0.0; 3],
        crate::auth::AuthSession::new(x25519_dalek::StaticSecret::from([13u8; 32])),
    );
    client.transport.connected.store(true, Ordering::Release);
    client.transport.in_use.store(true, Ordering::Release);
    Arc::new(client)
}

pub(super) fn observer_full_frame(peer_id: u16, sequence: u8, payload: &[u8]) -> (u8, Vec<u8>) {
    let large = peer_id > u8::MAX as u16;
    let mut full = Vec::with_capacity(payload.len() + if large { 5 } else { 4 });
    if large {
        full.extend_from_slice(&peer_id.to_le_bytes());
    } else {
        full.push(peer_id as u8);
    }
    full.push(0); // server-to-client interval byte
    full.push(sequence);
    full.extend_from_slice(payload);
    (
        if large {
            channels::PLAYER_AVATAR_HIGH_LARGE
        } else {
            channels::PLAYER_AVATAR_HIGH
        },
        full,
    )
}

fn open_client_datagram(key: &[u8; 32], packet: &[u8]) -> Vec<u8> {
    let tag_start = packet.len() - 24;
    let mut nonce = [0u8; 12];
    nonce[..8].copy_from_slice(&packet[packet.len() - 8..]);
    let mut plaintext = packet[..tag_start].to_vec();
    ChaCha20Poly1305::new(key.into())
        .decrypt_in_place_detached(
            Nonce::from_slice(&nonce),
            &packet[..1],
            &mut plaintext[1..],
            Tag::from_slice(&packet[tag_start..tag_start + 16]),
        )
        .unwrap();
    plaintext
}

fn write_packed_bits_reference(
    destination: &mut [u8],
    bit_offset: usize,
    value: u64,
    bit_count: usize,
) {
    for bit in 0..bit_count {
        let offset = bit_offset + bit;
        let mask = 1u8 << (offset & 7);
        if value & (1u64 << bit) == 0 {
            destination[offset >> 3] &= !mask;
        } else {
            destination[offset >> 3] |= mask;
        }
    }
}
