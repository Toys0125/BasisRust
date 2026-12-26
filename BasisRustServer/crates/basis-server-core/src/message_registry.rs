//! Application callbacks for Basis' server-only and multiplexed plugin channels.
use super::ServerState;
use anyhow::{ensure, Result};
use basis_protocol::{
    channels,
    io::NetWriter,
    messages::{core_message_supply, BasisMessageDescriptor, BasisSerialize},
};
use basis_transport::{DeliveryMethod, PeerSession};
use bytes::Bytes;
use std::collections::HashMap;

const FIRST_PLUGIN: u16 = channels::TOTAL_CHANNELS as u16;
const MULTIPLEXED: u8 = 1;
type Handler = Box<dyn Fn(&PeerSession, DeliveryMethod, &[u8]) + Send + Sync>;

struct Plugin {
    descriptor: BasisMessageDescriptor,
    handler: Handler,
}

/// Per-server callbacks, configured before startup. Callbacks run synchronously
/// under the sender's session lease. Queue expensive work outside the callback.
///
/// ```no_run
/// use basis_protocol::config::ServerConfig;
/// use basis_server_core::{ServerMessageRegistry, ServerState};
/// use basis_server_storage::backend::StorageBackendRegistry;
/// use basis_transport::DeliveryMethod;
/// use std::path::Path;
///
/// # async fn start(config: ServerConfig, base: &Path) -> anyhow::Result<()> {
/// let mut messages = ServerMessageRegistry::default();
/// messages.on_server_bound(|peer, _, body| {
///     println!("peer {} sent {} bytes to the server", peer.peer_id(), body.len());
/// });
/// messages.register_plugin("example.ping", 1, DeliveryMethod::ReliableOrdered,
///     |peer, _, body| println!("ping from {} ({} bytes)", peer.peer_id(), body.len()))?;
/// let (state, shutdown) = ServerState::start_with_registries(
///     config, base, &base.join("config/config.xml"),
///     StorageBackendRegistry::default(), messages,
/// ).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Default)]
pub struct ServerMessageRegistry {
    server_bound: Option<Handler>,
    plugins: Vec<Plugin>,
    by_name: HashMap<String, u16>,
}

fn plugin_channel(delivery: DeliveryMethod) -> u8 {
    match delivery {
        DeliveryMethod::Sequenced => channels::PLUGIN_SEQUENCED,
        DeliveryMethod::Unreliable => channels::PLUGIN_UNRELIABLE,
        DeliveryMethod::ReliableOrdered
        | DeliveryMethod::ReliableUnordered
        | DeliveryMethod::ReliableSequenced => channels::PLUGIN_RELIABLE,
    }
}

impl ServerMessageRegistry {
    /// Receive the raw SendServerSideMessage data. With no handler the server
    /// discards it locally, just like the optional C# OnServerReceived callback.
    pub fn on_server_bound(
        &mut self,
        handler: impl Fn(&PeerSession, DeliveryMethod, &[u8]) + Send + Sync + 'static,
    ) {
        self.server_bound = Some(Box::new(handler));
    }

    /// Assign an ID in registration order starting at 64. The catalog and the
    /// handler table use the same immutable record for each plugin.
    pub fn register_plugin(
        &mut self,
        name: &str,
        version: u8,
        delivery: DeliveryMethod,
        handler: impl Fn(&PeerSession, DeliveryMethod, &[u8]) + Send + Sync + 'static,
    ) -> Result<u16> {
        ensure!(
            !name.trim().is_empty()
                && !name.starts_with("basis.core.")
                && name.len() < u16::MAX as usize,
            "invalid or reserved plugin name"
        );
        ensure!(!self.by_name.contains_key(name), "duplicate plugin name");
        let id = u16::try_from(self.plugins.len() + usize::from(FIRST_PLUGIN))?;
        self.plugins.push(Plugin {
            descriptor: BasisMessageDescriptor {
                id,
                version,
                channel: plugin_channel(delivery),
                flags: MULTIPLEXED,
                name: name.to_owned(),
            },
            handler: Box::new(handler),
        });
        self.by_name.insert(name.to_owned(), id);
        Ok(id)
    }

    pub(super) fn encode_supply(&self) -> Result<Bytes> {
        let mut supply = core_message_supply();
        supply
            .descriptors
            .extend(self.plugins.iter().map(|p| p.descriptor.clone()));
        let mut writer = NetWriter::new();
        writer.put_u8(channels::REGISTRY_SUB_SUPPLY);
        supply.serialize(&mut writer)?;
        ensure!(
            writer.len() <= basis_transport::MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES,
            "plugin registry exceeds the reliable transport limit"
        );
        Ok(Bytes::from(writer.into_vec()))
    }

    fn plugin(&self, id: u16) -> Option<&Plugin> {
        self.plugins.get(usize::from(id.checked_sub(FIRST_PLUGIN)?))
    }

    pub(super) fn dispatch(
        &self,
        session: &PeerSession,
        channel: u8,
        delivery: DeliveryMethod,
        payload: &[u8],
    ) -> bool {
        if channel == channels::SERVER_BOUND {
            if let Some(handler) = &self.server_bound {
                handler(session, delivery, payload);
            }
            return true;
        }
        let Some((id, body)) = payload.split_first_chunk::<2>() else {
            return false;
        };
        let Some(plugin) = self.plugin(u16::from_le_bytes(*id)) else {
            return false;
        };
        if plugin.descriptor.channel != channel || plugin_channel(delivery) != channel {
            return false;
        }
        (plugin.handler)(session, delivery, body);
        true
    }
}

impl ServerState {
    /// Send to one current, authenticated session. As in Basis, a peer that
    /// hasn't sent a subscription yet is unfiltered. An empty subscription opts out.
    pub async fn send_plugin(
        &self,
        session: &PeerSession,
        name: &str,
        payload: &[u8],
    ) -> Result<bool> {
        let Some(&id) = self.messages.by_name.get(name) else {
            return Ok(false);
        };
        let Some(_lease) = session.try_read_lease() else {
            return Ok(false);
        };
        let peer = session.peer_id();
        if !self.transport.is_current_session(session)
            || !self.authenticated_peers.contains_key(&peer)
            || self
                .message_subscriptions
                .get(&peer)
                .is_some_and(|ids| !ids.contains(&id))
        {
            return Ok(false);
        }
        let channel = self
            .messages
            .plugin(id)
            .expect("registered plugin")
            .descriptor
            .channel;
        let delivery = match channel {
            channels::PLUGIN_SEQUENCED => DeliveryMethod::Sequenced,
            channels::PLUGIN_UNRELIABLE => DeliveryMethod::Unreliable,
            _ => DeliveryMethod::ReliableOrdered,
        };
        let mut writer = NetWriter::new();
        writer.put_u16(id);
        writer.put_bytes(payload);
        self.transport
            .send_session(session, channel, delivery, writer.as_slice())
            .await?;
        self.statistics
            .outbound_packets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_registry_preserves_core_manifest_and_duplicate_names_are_rejected() {
        let mut messages = ServerMessageRegistry::default();
        let mut original = NetWriter::new();
        original.put_u8(channels::REGISTRY_SUB_SUPPLY);
        core_message_supply().serialize(&mut original).unwrap();
        assert_eq!(&messages.encode_supply().unwrap()[..], original.as_slice());
        let mut add = |name: &str| {
            messages.register_plugin(name, 1, DeliveryMethod::ReliableOrdered, |_, _, _| {})
        };
        assert!(add("").is_err());
        assert!(add("basis.core.scene.data").is_err());
        assert_eq!(add("custom").unwrap(), 64);
        assert!(add("custom").is_err());
        assert_eq!(add("custom.second").unwrap(), 65);
    }
}
