//! Per-connection login, DID challenge and outgoing packet state.
use crate::config::Config;
use crate::identity::Identity;
use crate::wire::{
    build_connection_payload, build_connection_payload_for_version, is_v55_version_rejection,
};
use anyhow::{anyhow, Result};
use basis_protocol::io::NetReader;
use basis_protocol::login::{connection_payload_hash, did_login_transcript};
use basis_protocol::messages::{BasisDeserialize, BytesMessage, ReadyMessage};
use basis_protocol::version::{LEGACY_SERVER_VERSION, SERVER_VERSION};
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use hkdf::Hkdf;
use sha2::Sha256;
use std::fmt;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Mutex as StdMutex;
use tracing::error;
use x25519_dalek::{PublicKey, StaticSecret};

/// Keep signing keys, traffic keys and password-bearing payloads out of Debug,
/// including alternate formatting and while their mutexes are held.
pub(crate) struct Redacted<T>(T);

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt("<redacted>", f)
    }
}

impl<T> Deref for Redacted<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

type KeyAndCounter = ([u8; 32], u64);

#[derive(Debug)]
pub(crate) struct AuthSession {
    pub(crate) identity: Redacted<Identity>,
    connection_secret: Redacted<[u8; 32]>,
    pub(crate) connection_public: [u8; 32],
    pub(crate) connection_payload_hash: StdMutex<[u8; 32]>,
    pub(crate) sealed_outbound: Redacted<StdMutex<Option<KeyAndCounter>>>,
    /// Version for this exact connection; v55 is permitted only after a matching
    /// structured rejection from the target server.
    pub(crate) protocol_version: AtomicU16,
    pub(crate) legacy_retry_payload: Redacted<StdMutex<Option<Vec<u8>>>>,
}

pub(crate) enum LoginRejection {
    Disconnect,
    Duplicate,
    Retry(Vec<u8>),
}

impl AuthSession {
    pub(crate) fn new(secret: StaticSecret) -> Self {
        Self {
            identity: Redacted(Identity::random()),
            connection_public: PublicKey::from(&secret).to_bytes(),
            connection_secret: Redacted(secret.to_bytes()),
            connection_payload_hash: StdMutex::new([0; 32]),
            sealed_outbound: Redacted(StdMutex::new(None)),
            protocol_version: AtomicU16::new(SERVER_VERSION),
            legacy_retry_payload: Redacted(StdMutex::new(None)),
        }
    }

    pub(crate) fn begin_login(
        &self,
        config: &Config,
        ready: &ReadyMessage,
        in_use: &AtomicBool,
    ) -> Result<Vec<u8>> {
        let payload = build_connection_payload(config, ready, &self.connection_public)?;
        let legacy_payload = if !config.client_settings.disable_v55_fallback {
            Some(build_connection_payload_for_version(
                config,
                ready,
                &self.connection_public,
                LEGACY_SERVER_VERSION,
            )?)
        } else {
            None
        };
        let mut reader = NetReader::new(&payload);
        let _version = reader.get_u16()?;
        basis_protocol::application::NetworkApplication::try_read(&mut reader)
            .ok_or_else(|| anyhow!("invalid connection application"))?;
        BytesMessage::deserialize(&mut reader)?;
        let payload_hash = connection_payload_hash(reader.remaining_slice());
        if in_use.swap(true, Ordering::SeqCst) {
            error!("Call Shutdown First!");
            return Err(anyhow!("Call Shutdown First!"));
        }
        *self.connection_payload_hash.lock().unwrap() = payload_hash;
        *self.sealed_outbound.lock().unwrap() = None;
        self.protocol_version
            .store(SERVER_VERSION, Ordering::Release);
        *self.legacy_retry_payload.lock().unwrap() = legacy_payload;
        Ok(payload)
    }

    pub(crate) fn accepted(&self) {
        // Once the connection is established, the fallback payload is obsolete.
        self.legacy_retry_payload.lock().unwrap().take();
    }

    /// Only called for a disconnect matching the active connection number and timestamp.
    pub(crate) fn rejection(
        &self,
        payload: &[u8],
        connected: bool,
        in_use: bool,
    ) -> LoginRejection {
        if !is_v55_version_rejection(payload) {
            return LoginRejection::Disconnect;
        }
        let mut legacy = self.legacy_retry_payload.lock().unwrap();
        // Late repeats of the original v56 rejection must not tear down a v55 retry.
        if self.protocol_version.load(Ordering::Acquire) == LEGACY_SERVER_VERSION {
            return LoginRejection::Duplicate;
        }
        if connected || !in_use {
            return LoginRejection::Disconnect;
        }
        let Some(payload) = legacy.take() else {
            return LoginRejection::Disconnect;
        };
        if self
            .protocol_version
            .compare_exchange(
                SERVER_VERSION,
                LEGACY_SERVER_VERSION,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return LoginRejection::Disconnect;
        }
        LoginRejection::Retry(payload)
    }

    pub(crate) fn challenge_response(&self, payload: &[u8]) -> Result<Option<Vec<u8>>> {
        // The server challenge is cleartext. A new reliable sequence must
        // never restart an established key's nonce/counter stream.
        if self.protocol_version.load(Ordering::Acquire) != LEGACY_SERVER_VERSION
            && self.sealed_outbound.lock().unwrap().is_some()
        {
            return Ok(None);
        }
        let mut reader = NetReader::new(payload);
        let nonce = BytesMessage::deserialize(&mut reader)?.data;
        if self.protocol_version.load(Ordering::Acquire) == LEGACY_SERVER_VERSION {
            anyhow::ensure!(
                nonce.len() == 32 && reader.remaining() == 0,
                "malformed protocol-55 DID challenge"
            );
            let response = self.identity.response_payload(&nonce)?;
            return Ok(Some(response));
        }
        let server_key = BytesMessage::deserialize(&mut reader)?.data;
        let server_uuid = String::from_utf8(BytesMessage::deserialize(&mut reader)?.data)?;
        anyhow::ensure!(
            nonce.len() >= 32 && server_key.len() == 32 && reader.remaining() == 0,
            "malformed protocol-56 DID login challenge"
        );
        let server_public: [u8; 32] = server_key.try_into().expect("length checked");
        let shared = StaticSecret::from(*self.connection_secret)
            .diffie_hellman(&PublicKey::from(server_public));
        anyhow::ensure!(shared.as_bytes() != &[0u8; 32], "invalid server X25519 key");
        let mut salt = [0u8; 64];
        salt[..32].copy_from_slice(&self.connection_public);
        salt[32..].copy_from_slice(&server_public);
        let mut key = [0u8; 32];
        Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes())
            .expand(b"basis-server-link-v1-c2s", &mut key)
            .map_err(|_| anyhow!("cannot derive client-to-server key"))?;
        let transcript = did_login_transcript(
            &self.identity.did_key(),
            &server_uuid,
            &nonce,
            &self.connection_public,
            &server_public,
            &self.connection_payload_hash.lock().unwrap(),
        )?;
        let response = self.identity.response_payload(&transcript)?;
        {
            let mut outbound = self.sealed_outbound.lock().unwrap();
            // Concurrent receive paths may have processed another challenge
            // while this transcript was being built. Install the key once.
            if outbound.is_some() {
                return Ok(None);
            }
            *outbound = Some((key, 0));
        }
        Ok(Some(response))
    }

    pub(crate) fn seal_connected(&self, bytes: &[u8]) -> Result<Option<Vec<u8>>> {
        anyhow::ensure!(!bytes.is_empty(), "cannot seal an empty datagram");
        let datagram = {
            let mut guard = self.sealed_outbound.lock().unwrap();
            if let Some((key, counter)) = guard.as_mut() {
                *counter = counter
                    .checked_add(1)
                    .filter(|next| *next <= i64::MAX as u64)
                    .ok_or_else(|| anyhow!("client datagram encryption counter exhausted"))?;
                let mut nonce = [0u8; 12];
                nonce[..8].copy_from_slice(&counter.to_le_bytes());
                let mut packet = bytes.to_vec();
                let cipher = ChaCha20Poly1305::new((&*key).into());
                let tag = cipher
                    .encrypt_in_place_detached(
                        Nonce::from_slice(&nonce),
                        &bytes[..1],
                        &mut packet[1..],
                    )
                    .map_err(|_| anyhow!("cannot encrypt client datagram"))?;
                packet.extend_from_slice(&tag);
                packet.extend_from_slice(&counter.to_le_bytes());
                Some(packet)
            } else {
                None
            }
        };
        Ok(datagram)
    }
}
