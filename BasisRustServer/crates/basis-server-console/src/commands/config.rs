use super::{
    command,
    Action::Config,
    Argument::{Field, Value},
    Command, Console,
};
use basis_protocol::config::ServerConfig;
use basis_server_core::ServerState;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Op {
    Legacy,
    List,
    Get,
    Set,
    Save,
}

pub(super) const COMMANDS: &[Command] = &[
    command("get", "Read a config field.", Config(Op::Get)).args(&[Field]),
    command(
        "set",
        "Apply a config value live without saving.",
        Config(Op::Set),
    )
    .args(&[Field, Value]),
    command("save", "Save the current config to disk.", Config(Op::Save)),
    command("list", "List current config values.", Config(Op::List)),
];

pub(super) fn handle(console: &mut Console, op: Op, args: &[&str]) {
    let server = &console.server;
    match (op, args) {
        (Op::Legacy | Op::List, []) => print_config(server, console.config_dirty),
        (Op::Save, []) => match server.config.read().save(&console.config_path) {
            Ok(()) => {
                console.config_dirty = false;
                println!("Saved config to: {}", console.config_path.display());
            }
            Err(err) => println!("Failed to save config: {err}"),
        },
        (Op::Get | Op::Legacy, [field]) => print_config_field(server, field),
        (Op::Set | Op::Legacy, [field, rest @ ..]) if !rest.is_empty() => {
            set_config_field_live(console, field, &rest.join(" "));
        }
        (Op::Get, _) => println!("Usage: /config get <field>"),
        (Op::Set, _) => println!("Usage: /config set <field> <value>"),
        _ => println!("Usage: /config [list] | /config save"),
    }
}

fn print_config(server: &ServerState, dirty: bool) {
    let config = server.config.read();
    let mut fields = config.field_names();
    fields.sort_by_key(|field| field.to_ascii_lowercase());
    println!(
        "{} settings{}:",
        fields.len(),
        if dirty { " (unsaved live changes)" } else { "" }
    );
    for field in fields {
        let value = display_config_value(&config, &field);
        println!("  {field} = {value}");
    }
}

fn print_config_field(server: &ServerState, field: &str) {
    let config = server.config.read();
    if config.get_field(field).is_none() {
        println!("Unknown config field {field}");
        return;
    }
    println!("{field}: {}", display_config_value(&config, field));
}

fn display_config_value(config: &ServerConfig, field: &str) -> String {
    if ServerConfig::is_secret_field_name(field) {
        return match config.get_field(field).as_deref() {
            Some("") | None => "<empty>".to_string(),
            Some(_) => "<redacted>".to_string(),
        };
    }
    config.get_field(field).unwrap_or_default()
}

fn set_config_field_live(console: &mut Console, field: &str, value: &str) {
    let server = &console.server;
    {
        let mut config = server.config.write();
        if let Err(err) = config.set_live_field(field, value) {
            println!("Failed to set {field}: {err}");
            return;
        }
    }

    console
        .runtime
        .block_on(server.refresh_runtime_config_live());
    console.config_dirty = true;

    let displayed_value = if ServerConfig::is_secret_field_name(field) {
        "<redacted>"
    } else {
        value
    };
    if config_field_requires_restart(field) {
        println!(
            "Set {field} to {displayed_value} in the live config. This field requires a server restart to fully take effect. Use /config save to persist it."
        );
    } else {
        println!("Set {field} to {displayed_value} live. Use /config save to persist it.");
    }
}

fn config_field_requires_restart(field: &str) -> bool {
    [
        "NetworkStackId",
        "SetPort",
        "UseNativeSockets",
        "IPv6Enabled",
        "OverrideAutoDiscoveryOfIpv",
        "IPv4Address",
        "IPv6Address",
        "HealthCheckHost",
        "HealthCheckPort",
        "HealthPath",
        "EnableConsole",
        "HasFileSupport",
    ]
    .iter()
    .any(|candidate| candidate.eq_ignore_ascii_case(field))
}
