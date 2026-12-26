use super::{
    command, print_help,
    Action::Perm,
    Argument::{Group, NewGroup, NewUser, Node, Parent, Path, User},
    Command,
};
use basis_server_core::ServerState;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Op {
    Help,
    Category,
    Path,
    SetPath,
    Load,
    LoadFrom,
    Save,
    SaveTo,
    Reload,
    Defaults,
    Check,
    ListUsers,
    CreateUser,
    UserInfo,
    AddUserNode,
    RemoveUserNode,
    AddUserGroup,
    RemoveUserGroup,
    Effective,
    ListGroups,
    CreateGroup,
    GroupInfo,
    AddGroupNode,
    RemoveGroupNode,
    AddParent,
    RemoveParent,
}

pub(super) const COMMANDS: &[Command] = &[
    command("help", "Show permission commands.", Perm(Op::Help)),
    command("path", "Show the permissions file path.", Perm(Op::Path)).children(&[command(
        "set",
        "Change the permissions file path.",
        Perm(Op::SetPath),
    )
    .args(&[Path])]),
    command("load", "Load permissions.", Perm(Op::Load)).children(&[command(
        "from",
        "Load permissions from a different file.",
        Perm(Op::LoadFrom),
    )
    .args(&[Path])]),
    command("save", "Save permissions.", Perm(Op::Save)).children(&[command(
        "to",
        "Export a copy of permissions.",
        Perm(Op::SaveTo),
    )
    .args(&[Path])]),
    command("reload", "Save and reload permissions.", Perm(Op::Reload)),
    command(
        "defaults",
        "Ensure default groups exist.",
        Perm(Op::Defaults),
    ),
    command("check", "Check a user's permission.", Perm(Op::Check)).args(&[User, Node]),
    command("user", "Manage user permissions.", Perm(Op::Category)).children(&[
        command("list", "List permission users.", Perm(Op::ListUsers)),
        command("create", "Ensure a user exists.", Perm(Op::CreateUser)).args(&[NewUser]),
        command("info", "Show direct permissions.", Perm(Op::UserInfo)).args(&[User]),
        command("node", "Edit direct user nodes.", Perm(Op::Category)).children(&[
            command("add", "Add a user node.", Perm(Op::AddUserNode)).args(&[User, Node]),
            command("remove", "Remove a user node.", Perm(Op::RemoveUserNode)).args(&[User, Node]),
        ]),
        command("group", "Edit group membership.", Perm(Op::Category)).children(&[
            command("add", "Add a user to a group.", Perm(Op::AddUserGroup)).args(&[User, Group]),
            command(
                "remove",
                "Remove a user from a group.",
                Perm(Op::RemoveUserGroup),
            )
            .args(&[User, Group]),
        ]),
        command("effective", "Show effective rules.", Perm(Op::Effective)).args(&[User]),
    ]),
    command("group", "Manage group permissions.", Perm(Op::Category)).children(&[
        command("list", "List permission groups.", Perm(Op::ListGroups)),
        command("create", "Ensure a group exists.", Perm(Op::CreateGroup)).args(&[NewGroup]),
        command(
            "info",
            "Show direct group permissions.",
            Perm(Op::GroupInfo),
        )
        .args(&[Group]),
        command("node", "Edit group nodes.", Perm(Op::Category)).children(&[
            command("add", "Add a group node.", Perm(Op::AddGroupNode)).args(&[Group, Node]),
            command("remove", "Remove a group node.", Perm(Op::RemoveGroupNode))
                .args(&[Group, Node]),
        ]),
        command("parent", "Edit group inheritance.", Perm(Op::Category)).children(&[
            command("add", "Add a parent group.", Perm(Op::AddParent)).args(&[Group, Parent]),
            command("remove", "Remove a parent group.", Perm(Op::RemoveParent))
                .args(&[Group, Parent]),
        ]),
    ]),
];

pub(super) fn handle(server: &ServerState, op: Op, args: &[&str]) {
    let permissions = &server.permissions;
    match (op, args) {
        (Op::Help, []) => {
            println!("Permission commands:");
            print_help("/perm ", COMMANDS);
            println!("Use '-node' to deny when adding nodes.");
        }
        (Op::Path, []) => println!(
            "permissions.xml path: {}",
            permissions.get_xml_path().display()
        ),
        (Op::SetPath, rest) if !rest.is_empty() => {
            let path = PathBuf::from(rest.join(" "));
            permissions.set_xml_path(path);
            println!(
                "Set permissions.xml path to: {}",
                permissions.get_xml_path().display()
            );
        }
        (Op::Load, []) => match permissions.load_from_xml() {
            Ok(()) => println!(
                "Loaded permissions from: {}",
                permissions.get_xml_path().display()
            ),
            Err(err) => println!("Failed to load permissions: {err}"),
        },
        (Op::LoadFrom, rest) if !rest.is_empty() => {
            let path = PathBuf::from(rest.join(" "));
            match permissions.load_from_xml_path(path.clone()) {
                Ok(()) => println!("Loaded permissions from: {}", path.display()),
                Err(err) => println!("Failed to load permissions: {err}"),
            }
        }
        (Op::Save, []) => match permissions.save_to_xml() {
            Ok(()) => println!(
                "Saved permissions to: {}",
                permissions.get_xml_path().display()
            ),
            Err(err) => println!("Failed to save permissions: {err}"),
        },
        (Op::SaveTo, rest) if !rest.is_empty() => {
            let path = PathBuf::from(rest.join(" "));
            match permissions.save_to_xml_path(&path) {
                Ok(()) => println!("Saved permissions to: {}", path.display()),
                Err(err) => println!("Failed to save permissions: {err}"),
            }
        }
        (Op::Reload, []) => match permissions.save_to_xml() {
            Ok(()) => match permissions.load_from_xml() {
                Ok(()) => println!("Reloaded permissions (save -> load)."),
                Err(err) => println!("Saved permissions, but failed to load: {err}"),
            },
            Err(err) => println!("Failed to save permissions: {err}"),
        },
        (Op::Defaults, []) => {
            permissions.ensure_defaults();
            println!("Ensured default permission groups.");
        }
        (Op::ListUsers, []) => print_names("Users", permissions.user_ids()),
        (Op::Check, [uuid, rest @ ..]) if !rest.is_empty() => {
            let node = rest.join(" ");
            println!(
                "Check: uuid={} node={} => {}",
                uuid,
                node,
                if permissions.has(uuid, &node) {
                    "ALLOW"
                } else {
                    "DENY"
                }
            );
        }
        (Op::CreateUser, [uuid]) => {
            permissions.get_or_create_user(uuid);
            println!("User ensured: {uuid}");
        }
        (Op::UserInfo, [uuid]) => {
            if let Some(user) = permissions.user(uuid) {
                println!("User: {}", user.uuid);
                println!(
                    "Groups ({}): {}",
                    user.groups.len(),
                    sorted_values(&user.groups)
                );
                println!(
                    "Nodes ({}): {}",
                    user.nodes.len(),
                    sorted_values(&user.nodes)
                );
            } else {
                println!("User not found: {uuid}");
            }
        }
        (Op::AddUserNode, [uuid, rest @ ..]) if !rest.is_empty() => {
            let node = rest.join(" ");
            permissions.add_user_node(uuid, &node);
            println!("Added user node: {uuid} -> {node}");
        }
        (Op::RemoveUserNode, [uuid, rest @ ..]) if !rest.is_empty() => {
            let node = rest.join(" ");
            if permissions.remove_user_node(uuid, &node) {
                println!("Removed user node: {uuid} -> {node}");
            } else if permissions.user(uuid).is_none() {
                println!("User not found: {uuid}");
            } else {
                println!("User node not found: {uuid} -> {node}");
            }
        }
        (Op::AddUserGroup, [uuid, rest @ ..]) if !rest.is_empty() => {
            let group = rest.join(" ");
            permissions.add_user_to_group(uuid, &group);
            println!("Added user to group: {uuid} -> {group}");
        }
        (Op::RemoveUserGroup, [uuid, rest @ ..]) if !rest.is_empty() => {
            let group = rest.join(" ");
            if permissions.remove_user_from_group(uuid, &group) {
                println!("Removed user from group: {uuid} -> {group}");
            } else if permissions.user(uuid).is_none() {
                println!("User not found: {uuid}");
            } else {
                println!("User group not found: {uuid} -> {group}");
            }
        }
        (Op::Effective, [uuid]) => {
            let mut allowed = permissions.allowed_rules(uuid);
            let mut denied = permissions.denied_rules(uuid);
            sort_case_insensitive(&mut allowed);
            sort_case_insensitive(&mut denied);
            println!("Effective rules for {uuid}:");
            println!("Allowed ({}): {}", allowed.len(), display_list(&allowed));
            println!("Denied ({}): {}", denied.len(), display_list(&denied));
        }
        (Op::ListGroups, []) => print_names("Groups", permissions.group_names()),
        (Op::CreateGroup, rest) if !rest.is_empty() => {
            let group = rest.join(" ");
            permissions.get_or_create_group(&group);
            println!("Group ensured: {group}");
        }
        (Op::GroupInfo, rest) if !rest.is_empty() => {
            let group = rest.join(" ");
            if let Some(group_info) = permissions.group(&group) {
                println!("Group: {}", group_info.name);
                println!(
                    "Parents ({}): {}",
                    group_info.parents.len(),
                    sorted_values(&group_info.parents)
                );
                println!(
                    "Nodes ({}): {}",
                    group_info.nodes.len(),
                    sorted_values(&group_info.nodes)
                );
            } else {
                println!("Group not found: {group}");
            }
        }
        (Op::AddGroupNode, [group, rest @ ..]) if !rest.is_empty() => {
            let node = rest.join(" ");
            permissions.add_group_node(group, &node);
            println!("Added group node: {group} -> {node}");
        }
        (Op::RemoveGroupNode, [group, rest @ ..]) if !rest.is_empty() => {
            let node = rest.join(" ");
            if permissions.remove_group_node(group, &node) {
                println!("Removed group node: {group} -> {node}");
            } else {
                println!("Group node not found: {group} -> {node}");
            }
        }
        (Op::AddParent, [group, rest @ ..]) if !rest.is_empty() => {
            let parent = rest.join(" ");
            permissions.add_group_parent(group, &parent);
            println!("Added parent: {group} -> {parent}");
        }
        (Op::RemoveParent, [group, rest @ ..]) if !rest.is_empty() => {
            let parent = rest.join(" ");
            if permissions.remove_group_parent(group, &parent) {
                println!("Removed parent: {group} -> {parent}");
            } else {
                println!("Parent not found: {group} -> {parent}");
            }
        }
        _ => println!("Unknown /perm command. Type /perm help"),
    }
}

fn print_names(label: &str, mut names: Vec<String>) {
    if names.is_empty() {
        println!("No {}.", label.to_ascii_lowercase());
    } else {
        sort_case_insensitive(&mut names);
        println!("{label} ({}):", names.len());
        for name in names {
            println!("- {name}");
        }
    }
}

fn sorted_values(values: &std::collections::HashSet<String>) -> String {
    let mut values: Vec<_> = values.iter().cloned().collect();
    sort_case_insensitive(&mut values);
    display_list(&values)
}

fn sort_case_insensitive(values: &mut [String]) {
    values.sort_by_key(|value| value.to_ascii_lowercase());
}

fn display_list(values: &[String]) -> String {
    if values.is_empty() {
        "(none)".to_string()
    } else {
        values.join(", ")
    }
}
