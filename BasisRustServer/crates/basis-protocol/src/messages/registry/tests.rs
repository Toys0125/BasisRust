use super::*;

#[test]
fn core_message_supply_matches_current_registry_shape() {
    let supply = core_message_supply();
    assert!(supply
        .descriptors
        .iter()
        .any(|d| d.id == 30 && d.name == "basis.core.avatar.delta"));
    assert!(supply
        .descriptors
        .iter()
        .any(|d| d.id == 55 && d.name == "basis.core.resource.modify"));
    assert!(supply
        .descriptors
        .iter()
        .any(|d| d.id == 60 && d.name == "basis.core.registry.control"));
    assert!(supply
        .descriptors
        .iter()
        .any(|d| d.id == 32 && d.name == "basis.core.storage"));
    assert!(supply
        .descriptors
        .iter()
        .any(|d| d.id == 4 && d.name == "basis.core.voice.announce"));
    assert!(!supply.descriptors.iter().any(|d| d.id == 33));
    assert!(supply
        .descriptors
        .iter()
        .all(|d| d.version == 1 && d.flags == 0));

    let mut writer = NetWriter::new();
    supply.serialize(&mut writer).unwrap();
    let mut reader = NetReader::new(writer.as_slice());
    assert_eq!(
        BasisMessageSupply::deserialize(&mut reader).unwrap(),
        supply
    );
}
