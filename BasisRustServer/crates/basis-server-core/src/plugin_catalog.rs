//! Built-in server plugins share one discovery catalog.
use basis_protocol::{
    channels, content_keys,
    messages::{BasisMessageDescriptor, BasisMessageSupply},
    screen_share,
};

pub(crate) fn add_descriptors(supply: &mut BasisMessageSupply) {
    for (id, name) in [
        #[cfg(feature = "avatar-hosting")]
        (
            basis_protocol::avatar_host::MESSAGE_ID,
            basis_protocol::avatar_host::MESSAGE_NAME,
        ),
        (screen_share::CONTROL_ID, screen_share::CONTROL_MESSAGE),
        (screen_share::MEDIA_ID, screen_share::MEDIA_MESSAGE),
        (content_keys::MESSAGE_ID, content_keys::MESSAGE_NAME),
        (crate::predownload::ID, crate::predownload::NAME),
    ] {
        supply.descriptors.push(BasisMessageDescriptor {
            id,
            version: 1,
            channel: channels::PLUGIN_RELIABLE,
            flags: 1,
            name: name.into(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn plugins_have_unique_manifest_ids_and_reliable_multiplexing() {
        let mut supply = basis_protocol::messages::core_message_supply();
        add_descriptors(&mut supply);
        let mut ids = std::collections::HashSet::new();
        assert!(supply.descriptors.iter().all(|d| ids.insert(d.id)));
        assert_eq!(
            ids.contains(&basis_protocol::avatar_host::MESSAGE_ID),
            cfg!(feature = "avatar-hosting")
        );
        assert!(ids.contains(&content_keys::MESSAGE_ID));
        for descriptor in supply.descriptors.iter().filter(|d| d.id >= 64) {
            assert_eq!(descriptor.channel, channels::PLUGIN_RELIABLE);
            assert_eq!(descriptor.flags, 1);
        }
    }
}
