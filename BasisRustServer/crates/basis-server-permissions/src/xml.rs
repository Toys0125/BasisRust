use super::store::{insert, key};
use super::{nodes, same, PermissionGroup, PermissionStore, PermissionUser};
use anyhow::{bail, ensure, Context, Result};
use quick_xml::{
    events::{BytesStart, Event},
    Reader,
};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    path::Path,
};

fn migrate(node: &str) -> String {
    if same(node, "basis.moderation.shout") {
        nodes::MODERATION_ANNOUNCE.to_string()
    } else if same(node, "-basis.moderation.shout") {
        format!("-{}", nodes::MODERATION_ANNOUNCE)
    } else {
        node.to_string()
    }
}

#[derive(Debug)]
struct Frame {
    tag: String,
    identity: Option<String>,
}

pub(super) fn load_permissions(path: &Path) -> Result<PermissionStore> {
    if !path.exists() {
        return Ok(PermissionStore::default());
    }
    let text = fs::read_to_string(path)
        .with_context(|| format!("reading permissions {}", path.display()))?;
    parse_permissions(text.trim_start_matches('\u{feff}'))
        .with_context(|| format!("parsing permissions {}", path.display()))
}
fn parse_permissions(text: &str) -> Result<PermissionStore> {
    ensure!(text.chars().all(|c| matches!(c as u32, 0x9 | 0xA | 0xD | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF)), "invalid XML character");
    let mut reader = Reader::from_str(text);
    reader.config_mut().check_comments = true;
    let mut seen_declaration = false;
    let mut store = PermissionStore::default();
    let mut stack: Vec<Frame> = Vec::new();
    let mut seen_root = false;
    loop {
        match reader.read_event()? {
            Event::Start(element) => {
                let frame = start_element(&reader, &element, &stack, &mut store, &mut seen_root)?;
                stack.push(frame);
            }
            Event::Empty(element) => {
                start_element(&reader, &element, &stack, &mut store, &mut seen_root)?;
            }
            Event::End(element) => {
                let frame = stack.pop().context("unexpected closing element")?;
                ensure!(
                    element.name().as_ref() == frame.tag.as_bytes(),
                    "mismatched closing element"
                );
            }
            Event::Text(text) => ensure!(
                text.xml_content()?.trim().is_empty(),
                "unexpected text in permissions XML"
            ),
            Event::DocType(_) => bail!("DTD is prohibited in permissions XML"),
            Event::CData(_) | Event::GeneralRef(_) => {
                bail!("unexpected content in permissions XML")
            }
            Event::Decl(_) => {
                ensure!(
                    !seen_root && !seen_declaration && stack.is_empty(),
                    "unexpected XML declaration"
                );
                seen_declaration = true;
            }
            Event::Comment(_) | Event::PI(_) => {}
            Event::Eof => break,
        }
    }
    ensure!(
        seen_root && stack.is_empty(),
        "missing or incomplete Permissions root"
    );
    Ok(store)
}
fn start_element(
    reader: &Reader<&[u8]>,
    element: &BytesStart<'_>,
    stack: &[Frame],
    store: &mut PermissionStore,
    seen_root: &mut bool,
) -> Result<Frame> {
    let tag = std::str::from_utf8(element.name().as_ref())?.to_string();
    let mut attributes = HashMap::new();
    for attribute in element.attributes() {
        let attribute = attribute?;
        ensure!(
            !attribute.value.contains(&b'<'),
            "unescaped < in XML attribute"
        );
        attributes.insert(
            std::str::from_utf8(attribute.key.as_ref())?.to_string(),
            attribute
                .decode_and_unescape_value(reader.decoder())?
                .into_owned(),
        );
    }
    let attr = |name: &str| -> Result<String> {
        let value = attributes
            .get(name)
            .with_context(|| format!("{tag} is missing {name}"))?;
        ensure!(!value.trim().is_empty(), "{tag} has empty {name}");
        Ok(value.clone())
    };
    let parent = stack.last().map(|f| f.tag.as_str()).unwrap_or("");
    let section = stack.get(1).map(|f| f.tag.as_str()).unwrap_or("");
    let mut identity = None;
    match (parent, tag.as_str()) {
        ("", "Permissions") => {
            ensure!(!*seen_root, "multiple XML roots");
            *seen_root = true;
        }
        ("Permissions", "Groups" | "Users" | "SeededDefaults") => {}
        ("Groups", "Group") => {
            let name = attr("name")?;
            if let Some(old) = key(&store.groups, &name) {
                store.groups.remove(&old);
            }
            store.groups.insert(
                name.clone(),
                PermissionGroup {
                    name: name.clone(),
                    ..Default::default()
                },
            );
            identity = Some(name);
        }
        ("Users", "User") => {
            let uuid = attr("uuid")?;
            if let Some(old) = key(&store.users, &uuid) {
                store.users.remove(&old);
            }
            store.users.insert(
                uuid.clone(),
                PermissionUser {
                    uuid: uuid.clone(),
                    ..Default::default()
                },
            );
            identity = Some(uuid);
        }
        ("SeededDefaults", "Group") => {
            let name = attr("name")?;
            let k = key(&store.seeded_defaults, &name).unwrap_or(name);
            store.seeded_defaults.entry(k.clone()).or_default();
            identity = Some(k);
        }
        ("User", "Group") if section == "Users" => {
            let user = stack
                .last()
                .and_then(|f| f.identity.as_ref())
                .context("missing user identity")?;
            insert(
                &mut store.users.get_mut(user).unwrap().groups,
                attr("name")?.trim(),
            );
        }
        ("Group", "Parent") if section == "Groups" => {
            let group = stack
                .last()
                .and_then(|f| f.identity.as_ref())
                .context("missing group identity")?;
            insert(
                &mut store.groups.get_mut(group).unwrap().parents,
                attr("name")?.trim(),
            );
        }
        ("Group" | "User", "Node") => {
            let k = stack
                .last()
                .and_then(|f| f.identity.as_ref())
                .context("missing node owner")?;
            let node = migrate(attr("value")?.trim());
            let set = match section {
                "Groups" => &mut store.groups.get_mut(k).context("missing group")?.nodes,
                "Users" => &mut store.users.get_mut(k).context("missing user")?.nodes,
                "SeededDefaults" => store
                    .seeded_defaults
                    .get_mut(k)
                    .context("missing seed group")?,
                _ => bail!("Node outside permission group/user"),
            };
            insert(set, &node);
        }
        _ => bail!("unexpected {tag} inside {parent}"),
    }
    Ok(Frame { tag, identity })
}

pub(super) fn save_permissions(path: &Path, store: &PermissionStore) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let mut out = String::from("<?xml version=\"1.0\"?>\n<Permissions>\n  <Groups>\n");
    let mut groups: Vec<_> = store.groups.values().collect();
    groups.sort_by(|a, b| a.name.cmp(&b.name));
    for group in groups {
        out.push_str(&format!("    <Group name=\"{}\">\n", escape(&group.name)));
        write_set(&mut out, "Parent", "name", &group.parents);
        write_set(&mut out, "Node", "value", &group.nodes);
        out.push_str("    </Group>\n");
    }
    out.push_str("  </Groups>\n  <Users>\n");
    let mut users: Vec<_> = store.users.values().collect();
    users.sort_by(|a, b| a.uuid.cmp(&b.uuid));
    for user in users {
        out.push_str(&format!("    <User uuid=\"{}\">\n", escape(&user.uuid)));
        write_set(&mut out, "Group", "name", &user.groups);
        write_set(&mut out, "Node", "value", &user.nodes);
        out.push_str("    </User>\n");
    }
    out.push_str("  </Users>\n  <SeededDefaults>\n");
    let mut seeded: Vec<_> = store.seeded_defaults.iter().collect();
    seeded.sort_by_key(|(name, _)| *name);
    for (name, nodes) in seeded {
        out.push_str(&format!("    <Group name=\"{}\">\n", escape(name)));
        write_set(&mut out, "Node", "value", nodes);
        out.push_str("    </Group>\n");
    }
    out.push_str("  </SeededDefaults>\n</Permissions>\n");
    // Keep the previous complete file if writing fails or the process stops before replacement.
    let temporary = path.with_extension("xml.tmp");
    let mut file = fs::File::create(&temporary)
        .with_context(|| format!("writing permissions {}", temporary.display()))?;
    file.write_all(out.as_bytes())
        .with_context(|| format!("writing permissions {}", temporary.display()))?;
    file.sync_all()
        .with_context(|| format!("syncing permissions {}", temporary.display()))?;
    drop(file);
    fs::rename(&temporary, path)
        .with_context(|| format!("replacing permissions {}", path.display()))?;
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)
            .with_context(|| format!("opening permissions directory {}", parent.display()))?
            .sync_all()
            .with_context(|| format!("syncing permissions directory {}", parent.display()))?;
    }
    Ok(())
}
fn write_set(out: &mut String, tag: &str, attribute: &str, set: &HashSet<String>) {
    let mut values: Vec<_> = set.iter().collect();
    values.sort();
    for value in values {
        out.push_str(&format!(
            "      <{tag} {attribute}=\"{}\" />\n",
            escape(value)
        ));
    }
}
fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\r', "&#13;")
        .replace('\n', "&#10;")
        .replace('\t', "&#9;")
}
