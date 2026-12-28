use crate::commands::{resolve, Argument, Command, COMMANDS};
use basis_protocol::permissions::{nodes, ordinal_ignore_case_key};
use basis_server_config::ServerConfig;
use basis_server_core::ServerState;
use rustyline::{
    completion::{Completer, FilenameCompleter, Pair},
    highlight::Highlighter,
    hint::Hinter,
    validate::Validator,
    Context as LineEditorContext, Helper,
};
use std::collections::BTreeMap;

pub(crate) struct ConsoleHelper {
    server: ServerState,
    filenames: FilenameCompleter,
}

impl ConsoleHelper {
    pub(crate) fn new(server: ServerState) -> Self {
        Self {
            server,
            filenames: FilenameCompleter::new(),
        }
    }

    fn config_field_pairs(&self, current: &str) -> Vec<Pair> {
        let config = self.server.config.read();
        let mut fields = config.field_names();
        fields.sort_by_key(|field| field.to_ascii_lowercase());
        fields
            .into_iter()
            .filter(|field| starts_with_ignore_ascii_case(field, current))
            .map(|field| {
                let value = if ServerConfig::is_secret_field_name(&field) {
                    "<redacted>".to_string()
                } else {
                    config
                        .get_field(&field)
                        .map(ToString::to_string)
                        .unwrap_or_default()
                };
                Pair {
                    display: format!("{field}  = {value}"),
                    replacement: field,
                }
            })
            .collect()
    }

    fn config_value_pairs(&self, field: &str, current: &str) -> Vec<Pair> {
        if ServerConfig::is_secret_field_name(field) {
            return Vec::new();
        }
        let config = self.server.config.read();
        let Some(value) = config.get_field(field).map(ToString::to_string) else {
            return Vec::new();
        };

        let mut values: Vec<(String, String)> = Vec::new();
        if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
            values.push(("true".to_string(), "true".to_string()));
            values.push(("false".to_string(), "false".to_string()));
        } else if field.eq_ignore_ascii_case("BasisUserRestrictionMode") {
            for value in ["Normal", "BanList", "AllowList", "RejoinOnly"] {
                values.push((value.to_string(), value.to_string()));
            }
        } else if !value.is_empty() {
            values.push((value.clone(), format!("{value}  (current)")));
        }

        values
            .into_iter()
            .filter(|(replacement, _)| starts_with_ignore_ascii_case(replacement, current))
            .map(|(replacement, display)| Pair {
                display,
                replacement,
            })
            .collect()
    }

    fn permission_user_pairs(&self, current: &str) -> Vec<Pair> {
        let mut users = BTreeMap::new();
        for uuid in self.server.permissions.user_ids() {
            users.insert(ordinal_ignore_case_key(&uuid), (uuid, None));
        }
        for peer in self.server.authenticated_peers.iter() {
            let uuid = &peer.metadata.player_uuid;
            users
                .entry(ordinal_ignore_case_key(uuid))
                .or_insert_with(|| {
                    (
                        uuid.clone(),
                        Some(peer.metadata.player_display_name.clone()),
                    )
                });
        }
        users
            .into_values()
            .filter(|(uuid, _)| starts_with_ignore_ascii_case(uuid, current))
            .map(|(uuid, display_name)| Pair {
                display: display_name
                    .map(|name| format!("{uuid}  ({name}, connected)"))
                    .unwrap_or_else(|| uuid.clone()),
                replacement: uuid,
            })
            .collect()
    }
}

impl Helper for ConsoleHelper {}
impl Highlighter for ConsoleHelper {}
impl Validator for ConsoleHelper {}

impl Hinter for ConsoleHelper {
    type Hint = String;
}

impl Completer for ConsoleHelper {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        ctx: &LineEditorContext<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let prefix = &line[..pos];
        let current_start = prefix
            .char_indices()
            .rev()
            .find_map(|(index, ch)| ch.is_whitespace().then_some(index + ch.len_utf8()))
            .unwrap_or(0);
        let current = &prefix[current_start..];
        let completed = prefix[..current_start]
            .split_whitespace()
            .collect::<Vec<_>>();
        if completed.is_empty() {
            return Ok((current_start, command_pairs(COMMANDS, current)));
        }

        let Some((command, args)) = resolve(&completed) else {
            return Ok((current_start, Vec::new()));
        };
        if matches!(command.arguments, [Argument::Path]) {
            return self.filenames.complete(line, pos, ctx);
        }

        let mut pairs = if args.is_empty() {
            command_pairs(command.children, current)
        } else {
            Vec::new()
        };
        match command.arguments.get(args.len()) {
            Some(Argument::Field) => pairs.extend(self.config_field_pairs(current)),
            Some(Argument::Value) => {
                if let Some(field) = args.last() {
                    pairs.extend(self.config_value_pairs(field, current));
                }
            }
            Some(Argument::User) => pairs.extend(self.permission_user_pairs(current)),
            Some(Argument::Group | Argument::Parent) => {
                pairs.extend(text_pairs(self.server.permissions.group_names(), current));
            }
            Some(Argument::Node) => {
                let nodes = nodes::ALL_NODES
                    .iter()
                    .flat_map(|node| [(*node).to_string(), format!("-{node}")])
                    .collect();
                pairs.extend(text_pairs(nodes, current));
            }
            Some(Argument::NewUser | Argument::NewGroup | Argument::Path) | None => {}
        }
        Ok((current_start, pairs))
    }
}

fn starts_with_ignore_ascii_case(value: &str, prefix: &str) -> bool {
    value
        .get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

fn command_pairs(commands: &[Command], current: &str) -> Vec<Pair> {
    commands
        .iter()
        .filter(|command| starts_with_ignore_ascii_case(command.name, current))
        .map(|command| Pair {
            replacement: command.name.to_string(),
            display: format!("{}  - {}", command.name, command.description),
        })
        .collect()
}

fn text_pairs(mut values: Vec<String>, current: &str) -> Vec<Pair> {
    values.sort_by_key(|value| value.to_ascii_lowercase());
    values
        .into_iter()
        .filter(|value| starts_with_ignore_ascii_case(value, current))
        .map(|value| Pair {
            display: value.clone(),
            replacement: value,
        })
        .collect()
}
