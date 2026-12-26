use super::{open_client_datagram, test_client};
use crate::config::Config;
use crate::identity::Identity;
use crate::wire::{
    build_connection_payload, build_connection_payload_for_version, is_v55_version_rejection,
    ready_message,
};
use basis_protocol::application::NetworkApplication;
use basis_protocol::channels;
use basis_protocol::io::{NetReader, NetWriter};
use basis_protocol::messages::BasisDeserialize;
use basis_protocol::version::{LEGACY_SERVER_VERSION, SERVER_VERSION};
use basis_transport::{DeliveryMethod, OutboundSeal, PacketProperty};
use ed25519_dalek::{Signature, Verifier};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time;

#[test]
fn connection_payload_propagates_oversized_login_password() {
    let config = Config {
        password: "p".repeat(65536),
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let error = build_connection_payload(&config, &ready, &[7; 32]).unwrap_err();
    assert_eq!(
        error.downcast_ref::<basis_protocol::io::NetWriteError>(),
        Some(&basis_protocol::io::NetWriteError::LengthOverflow {
            length: 65536,
            max: 65535
        })
    );
}

#[test]
fn connection_payload_propagates_oversized_avatar_buffer() {
    let config = Config::default();
    let mut ready = ready_message(&config, [0.0; 3]).unwrap();
    ready.client_avatar_change_message.byte_array = vec![0; 65536];
    let error = build_connection_payload(&config, &ready, &[7; 32]).unwrap_err();
    assert_eq!(
        error.downcast_ref::<basis_protocol::io::NetWriteError>(),
        Some(&basis_protocol::io::NetWriteError::LengthOverflow {
            length: 65536,
            max: 65535,
        })
    );
}

#[tokio::test]
async fn client_debug_redacts_connection_secrets() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(7, server.local_addr().unwrap()).await;
    *client.auth.sealed_outbound.lock().unwrap() =
        Some(OutboundSeal::test_with_counter(&[237; 32], 19));
    *client.auth.legacy_retry_payload.lock().unwrap() = Some(vec![251; 40]);
    let _held = client.auth.sealed_outbound.lock().unwrap();
    for debug in [format!("{client:?}"), format!("{client:#?}")] {
        assert!(debug.contains("identity: \"<redacted>\""));
        assert!(debug.contains("index: 7"));
        assert!(debug.contains("connection_secret: \"<redacted>\""));
        assert!(debug.contains("sealed_outbound: \"<redacted>\""));
        assert!(debug.contains("legacy_retry_payload: \"<redacted>\""));
        assert!(!debug.contains("13, 13, 13"));
        assert!(!debug.contains("237, 237, 237"));
        assert!(!debug.contains("251, 251, 251"));
    }
}

#[tokio::test]
async fn duplicate_start_preserves_active_connection_state() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    for version in [SERVER_VERSION, LEGACY_SERVER_VERSION] {
        let client = test_client(0, server.local_addr().unwrap()).await;
        let key = [9; 32];
        *client.auth.connection_payload_hash.lock().unwrap() = [71; 32];
        *client.auth.sealed_outbound.lock().unwrap() =
            Some(OutboundSeal::test_with_counter(&key, 19));
        client
            .auth
            .protocol_version
            .store(version, Ordering::Release);
        *client.auth.legacy_retry_payload.lock().unwrap() = Some(vec![42]);
        let error = client
            .start_client(&config, &ready, true)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Call Shutdown First!"));
        assert_eq!(
            *client.auth.connection_payload_hash.lock().unwrap(),
            [71; 32]
        );
        assert_eq!(
            client
                .auth
                .sealed_outbound
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .test_counter(),
            19
        );
        assert_eq!(
            client.auth.protocol_version.load(Ordering::Acquire),
            version
        );
        assert_eq!(
            *client.auth.legacy_retry_payload.lock().unwrap(),
            Some(vec![42])
        );
        assert!(client.transport.connected.load(Ordering::Acquire));
        assert!(client.transport.in_use.load(Ordering::Acquire));
        let packet = [PacketProperty::Ping as u8, 0, 0];
        let sealed = client.auth.seal_connected(&packet).unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(sealed[sealed.len() - 8..].try_into().unwrap()),
            20
        );
        assert_eq!(open_client_datagram(&key, &sealed), packet);
        let mut buffer = [0; 32];
        assert!(
            time::timeout(Duration::from_millis(20), server.recv(&mut buffer))
                .await
                .is_err()
        );
    }
}

#[test]
fn connection_payload_starts_with_v56_application_auth_key_and_ready() {
    let config = Config::default();
    let ready = ready_message(&config, [0.0, 0.0, 0.0]).unwrap();
    let payload = build_connection_payload(&config, &ready, &[7; 32]).unwrap();
    assert_eq!(SERVER_VERSION, 56);
    assert_eq!(&payload[0..2], &SERVER_VERSION.to_le_bytes());
    assert_eq!(payload[2], 1);
    let auth_len = u16::from_le_bytes([payload[3], payload[4]]) as usize;
    assert_eq!(&payload[5..5 + auth_len], b"default_password");
    assert_eq!(
        u16::from_le_bytes([payload[5 + auth_len], payload[6 + auth_len]]),
        32
    );
    assert_eq!(&payload[7 + auth_len..39 + auth_len], &[7; 32]);
    assert!(payload.len() > 39 + auth_len);
}

#[test]
fn v55_connection_payload_omits_ephemeral_key() {
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let payload =
        build_connection_payload_for_version(&config, &ready, &[7; 32], LEGACY_SERVER_VERSION)
            .unwrap();
    let mut reader = NetReader::new(&payload);
    assert_eq!(reader.get_u16().unwrap(), 55);
    let application = NetworkApplication::try_read(&mut reader).unwrap();
    assert!(application.matches(&config.company_name, &config.product_name));
    assert_eq!(
        reader.get_bytes_with_length().unwrap(),
        config.password.as_bytes()
    );
    let decoded =
        <basis_protocol::messages::ReadyMessage as BasisDeserialize>::deserialize(&mut reader)
            .unwrap();
    assert_eq!(
        decoded.player_meta_data_message,
        ready.player_meta_data_message
    );
    assert_eq!(
        decoded.client_avatar_change_message.byte_array,
        ready.client_avatar_change_message.byte_array
    );
    assert_eq!(
        decoded.local_avatar_sync_message,
        ready.local_avatar_sync_message
    );
    assert_eq!(reader.remaining(), 0);
}

fn version_rejection(server: u16, client: u16, kind: u8, timestamp: i64) -> Vec<u8> {
    let mut packet = NetWriter::new();
    packet.put_u8(PacketProperty::Disconnect as u8);
    packet.put_i64(timestamp);
    packet.put_u32(channels::REJECT_MAGIC);
    packet.put_u8(kind);
    packet.put_u16(server);
    packet.put_u16(client);
    packet.put_string("protocol version mismatch").unwrap();
    packet.into_vec()
}

#[tokio::test]
async fn v56_client_retries_v55_only_on_matching_structured_version_rejection() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.connected.store(false, Ordering::Release);
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    *client.auth.legacy_retry_payload.lock().unwrap() = Some(
        build_connection_payload_for_version(
            &config,
            &ready,
            &client.auth.connection_public,
            LEGACY_SERVER_VERSION,
        )
        .unwrap(),
    );
    let rejection = version_rejection(
        LEGACY_SERVER_VERSION,
        SERVER_VERSION,
        channels::REJECT_KIND_VERSION_MISMATCH,
        client.transport.connect_time,
    );
    assert!(is_v55_version_rejection(&rejection[9..]));
    client.handle_packet(&rejection).await.unwrap();
    assert_eq!(client.auth.protocol_version.load(Ordering::Acquire), 55);
    assert!(client.transport.in_use.load(Ordering::Acquire));
    assert!(client.auth.legacy_retry_payload.lock().unwrap().is_none());
    let mut buffer = [0; 4096];
    let length = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        PacketProperty::from_byte(buffer[0]),
        Some(PacketProperty::ConnectRequest)
    );
    let offset = 18 + buffer[17] as usize;
    let mut reader = NetReader::new(&buffer[offset..length]);
    assert_eq!(reader.get_u16().unwrap(), LEGACY_SERVER_VERSION);
    NetworkApplication::try_read(&mut reader).unwrap();
    assert_eq!(
        reader.get_bytes_with_length().unwrap(),
        config.password.as_bytes()
    );
    assert!(
        <basis_protocol::messages::ReadyMessage as BasisDeserialize>::deserialize(&mut reader)
            .is_ok()
    );
    assert_eq!(reader.remaining(), 0);
    // A delayed duplicate rejection cannot send a second request or abort the retry.
    client.handle_packet(&rejection).await.unwrap();
    assert!(client.transport.in_use.load(Ordering::Acquire));
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut buffer))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn v55_fallback_rejects_unrelated_or_malformed_reasons() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client.transport.connected.store(false, Ordering::Release);
    let mismatches = [
        version_rejection(
            54,
            SERVER_VERSION,
            channels::REJECT_KIND_VERSION_MISMATCH,
            0,
        ),
        version_rejection(55, 55, channels::REJECT_KIND_VERSION_MISMATCH, 0),
        version_rejection(55, 56, channels::REJECT_KIND_PASSWORD_REJECTED, 0),
        version_rejection(55, 56, channels::REJECT_KIND_VERSION_MISMATCH, 999),
    ];
    for packet in &mismatches {
        assert!(
            !is_v55_version_rejection(&packet[9..])
                || packet[1..9] != client.transport.connect_time.to_le_bytes()
        );
    }
    assert!(!is_v55_version_rejection(&[0, 0, 0]));
    let invalid = version_rejection(55, 56, channels::REJECT_KIND_PASSWORD_REJECTED, 0);
    client.handle_packet(&invalid).await.unwrap();
    assert_eq!(
        client.auth.protocol_version.load(Ordering::Acquire),
        SERVER_VERSION
    );
    assert!(!client.transport.in_use.load(Ordering::Acquire));
}

#[tokio::test]
async fn v55_did_challenge_uses_plaintext_nonce_signature() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    client
        .auth
        .protocol_version
        .store(LEGACY_SERVER_VERSION, Ordering::Release);
    let challenge = [21u8; 32];
    let mut payload = NetWriter::new();
    payload.put_bytes_with_length(&challenge).unwrap();
    client
        .handle_channeled(
            DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered),
            0,
            payload.as_slice(),
        )
        .await
        .unwrap();
    let mut buffer = [0; 256];
    let length = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buffer[0] & 0x1f, PacketProperty::Channeled as u8);
    assert_eq!(
        buffer[3],
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered)
    );
    let mut reader = NetReader::new(&buffer[4..length]);
    let response = basis_protocol::did::DidResponse::deserialize(&mut reader).unwrap();
    assert_eq!(reader.remaining(), 0);
    response
        .verify(&challenge, &client.auth.identity.verifying_key)
        .unwrap();
    assert!(client.auth.sealed_outbound.lock().unwrap().is_none());
}

#[tokio::test]
async fn repeated_v56_challenges_cannot_restart_the_encryption_counter() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let secret = x25519_dalek::StaticSecret::from([42u8; 32]);
    let server_public = x25519_dalek::PublicKey::from(&secret).to_bytes();
    let challenge = |nonce: u8| {
        let mut payload = NetWriter::new();
        payload.put_bytes_with_length(&[nonce; 32]).unwrap();
        payload.put_bytes_with_length(&server_public).unwrap();
        payload.put_bytes_with_length(b"test-server").unwrap();
        payload.into_vec()
    };
    let channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    client
        .handle_channeled(channel, 0, &challenge(21))
        .await
        .unwrap();
    let mut packet = [0u8; 512];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut packet))
        .await
        .unwrap()
        .unwrap();
    // Derive the peer's expected key independently of the client's installed state.
    let client_public = client.auth.connection_public;
    let shared = secret.diffie_hellman(&x25519_dalek::PublicKey::from(client_public));
    let key =
        basis_protocol::login::derive_uplink_key(shared.as_bytes(), &client_public, &server_public)
            .unwrap();
    let counter = || {
        client
            .auth
            .sealed_outbound
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .test_counter()
    };
    assert_eq!(counter(), 1);
    let response = open_client_datagram(&key, &packet[..len]);
    assert_eq!(response[3], channel);
    let pending = client.transport.pending_reliable.lock().await.len();

    // New reliable sequence, same server key, changed nonce: the reported attack.
    client
        .handle_channeled(channel, 1, &challenge(22))
        .await
        .unwrap();
    // Malformed later challenges must also leave the established stream untouched.
    client
        .handle_channeled(channel, 2, b"invalid")
        .await
        .unwrap();
    assert_eq!(counter(), 1);
    assert_eq!(
        client.transport.pending_reliable.lock().await.len(),
        pending
    );
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut packet))
            .await
            .is_err()
    );
    let next = [PacketProperty::Unreliable as u8, channels::SCENE, 9];
    client.send_connected(&next).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        i64::from_le_bytes(packet[len - 8..len].try_into().unwrap()),
        2
    );
    assert_eq!(open_client_datagram(&key, &packet[..len]), next);
}

#[tokio::test]
async fn exhausted_encryption_counter_does_not_fall_back_to_plaintext() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    *client.auth.sealed_outbound.lock().unwrap() =
        Some(OutboundSeal::test_with_counter(&[9; 32], i64::MAX));
    assert!(client
        .send_connected(&[PacketProperty::Ping as u8, 0, 0])
        .await
        .is_err());
    let mut packet = [0; 64];
    assert!(
        time::timeout(Duration::from_millis(30), server.recv(&mut packet))
            .await
            .is_err()
    );
}

#[test]
fn ready_message_includes_configured_additional_avatar_data() {
    let config = Config {
        additional_avatar_bytes: 2,
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let additional = &ready.local_avatar_sync_message.additional_avatar_datas;
    assert_eq!(additional.len(), 1);
    assert_eq!(additional[0].message_index, 0);
    assert_eq!(additional[0].data.len(), 2);
}

#[test]
fn connection_payload_supports_raw_application_names() {
    let config = Config {
        company_name: "Custom Company".to_string(),
        product_name: "Custom Product".to_string(),
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0, 0.0, 0.0]).unwrap();
    let payload = build_connection_payload(&config, &ready, &[7; 32]).unwrap();

    let mut reader = NetReader::new(&payload);
    assert_eq!(reader.get_u16().unwrap(), SERVER_VERSION);
    let application = NetworkApplication::try_read(&mut reader).unwrap();
    assert_eq!(application.company_name, "Custom Company");
    assert_eq!(application.product_name, "Custom Product");
    assert_eq!(reader.get_bytes_with_length().unwrap(), b"default_password");
    assert_eq!(reader.get_bytes_with_length().unwrap(), &[7; 32]);
}

#[test]
fn did_response_contains_signature_and_na_fragment() {
    let identity = Identity::random();
    let response = identity.response_payload(b"challenge").unwrap();
    let sig_len = u16::from_le_bytes([response[0], response[1]]) as usize;
    assert_eq!(sig_len, 64);
    let frag_start = 2 + sig_len;
    let frag_len = u16::from_le_bytes([response[frag_start], response[frag_start + 1]]) as usize;
    assert_eq!(&response[frag_start + 2..frag_start + 2 + frag_len], b"N/A");
    let sig = Signature::from_slice(&response[2..2 + sig_len]).unwrap();
    identity.verifying_key.verify(b"challenge", &sig).unwrap();
}

#[test]
fn duplicate_start_is_rejected_statefully() {
    let session = crate::auth::AuthSession::new(x25519_dalek::StaticSecret::from([13; 32]));
    let config = Config::default();
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let in_use = AtomicBool::new(false);
    session.begin_login(&config, &ready, &in_use).unwrap();
    assert!(in_use.load(Ordering::Acquire));
    assert!(session.begin_login(&config, &ready, &in_use).is_err());
}

#[tokio::test]
async fn disabled_fallback_rejects_a_matching_v55_version_mismatch_without_retrying() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        ip: "127.0.0.1".into(),
        port: server.local_addr().unwrap().port(),
        client_settings: crate::EnvSettings::read(
            |name| (name == "BASIS_CLIENT_DISABLE_V55_FALLBACK").then(|| "true".into()),
            1,
        )
        .clients,
        ..Config::default()
    };
    let ready = ready_message(&config, [0.0; 3]).unwrap();
    let client = crate::client::BasisClient::start(0, &config, ready, [0.0; 3], true)
        .await
        .unwrap();
    assert!(client.auth.legacy_retry_payload.lock().unwrap().is_none());
    let mut datagram = [0; 4096];
    time::timeout(Duration::from_secs(1), server.recv(&mut datagram))
        .await
        .unwrap()
        .unwrap();
    let rejection = version_rejection(
        LEGACY_SERVER_VERSION,
        SERVER_VERSION,
        channels::REJECT_KIND_VERSION_MISMATCH,
        client.transport.connect_time,
    );
    client.handle_packet(&rejection).await.unwrap();
    assert_eq!(
        client.auth.protocol_version.load(Ordering::Acquire),
        SERVER_VERSION
    );
    assert!(!client.transport.in_use.load(Ordering::Acquire));
    assert_eq!(
        server.try_recv(&mut datagram).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
