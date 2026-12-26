use super::*;
use basis_protocol::config::ServerConfig;
use rustyline::completion::{Completer, Pair};
use rustyline::Context;
use std::collections::HashSet;

#[test]
fn every_command_path_resolves_to_a_unique_descriptor_and_appears_in_help() {
    fn check(prefix: &str, entries: &[Command], help: &[String]) {
        let mut names = HashSet::new();
        for entry in entries {
            let path = format!("{prefix}{}", entry.name);
            assert!(names.insert(entry.name.to_ascii_lowercase()), "{path}");
            let words = path.split_whitespace().collect::<Vec<_>>();
            let (resolved, args) = resolve(&words).unwrap();
            assert_eq!(resolved.action, entry.action, "{path}");
            assert!(args.is_empty(), "{path}");
            if entry.action != Action::Perm(perm::Op::Category) {
                assert!(
                    help.iter()
                        .any(|line| line.starts_with(&format!("{path} "))),
                    "{path}"
                );
            }
            check(&format!("{path} "), entry.children, help);
        }
    }
    let mut help = Vec::new();
    help_lines("", COMMANDS, &mut help);
    help_lines("/perm ", perm::COMMANDS, &mut help);
    check("", COMMANDS, &help);
    assert!(help
        .iter()
        .any(|line| line.starts_with("/storage repair - ")));
    assert!(help
        .iter()
        .any(|line| line.starts_with("/perm group parent remove <group> <parent> - ")));
    assert!(resolve(&["/stor"]).is_none());
}

#[test]
fn matching_preserves_operands_after_case_insensitive_command_words() {
    let (cmd, args) = resolve(&["/PeRm", "user", "Node", "ADD", "User-A", "-Basis.Test"]).unwrap();
    assert_eq!(cmd.action, Action::Perm(perm::Op::AddUserNode));
    assert_eq!(args, ["User-A", "-Basis.Test"]);
    let (cmd, args) = resolve(&["/config", "ServerName", "Example", "Room"]).unwrap();
    assert_eq!(cmd.action, Action::Config(config::Op::Legacy));
    assert_eq!(args, ["ServerName", "Example", "Room"]);
    for (verb, expected) in [
        ("watch", Action::Live),
        ("LIVE", Action::Live),
        ("-v", Action::Verbose),
        ("verbose", Action::Verbose),
    ] {
        assert_eq!(resolve(&["/STATUS", verb]).unwrap().0.action, expected);
    }
}

async fn test_server() -> (ServerState, tokio::sync::oneshot::Sender<()>) {
    ServerState::start(
        ServerConfig {
            has_file_support: false,
            use_auth: false,
            password: "true".to_string(),
            set_port: 0,
            override_auto_discovery_of_ipv: true,
            ipv4_address: "127.0.0.1".into(),
            ..ServerConfig::default()
        },
        &std::env::temp_dir(),
    )
    .await
    .unwrap()
}

fn complete(helper: &ConsoleHelper, line: &str) -> (usize, Vec<Pair>) {
    let history = DefaultHistory::new();
    helper
        .complete(line, line.len(), &Context::new(&history))
        .unwrap()
}

fn replacements(helper: &ConsoleHelper, line: &str) -> Vec<String> {
    complete(helper, line)
        .1
        .into_iter()
        .map(|pair| pair.replacement)
        .collect()
}

#[tokio::test]
async fn storage_repair_is_completed_without_an_account_argument() {
    let (server, _shutdown) = test_server().await;
    server.permissions.get_or_create_user("Alice");
    let helper = ConsoleHelper::new(server.clone());
    let (start, pairs) = complete(&helper, "  /STORAGE   Re");
    assert_eq!(start, "  /STORAGE   ".len());
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].replacement, "repair");
    assert!(pairs[0].display.contains("accounting"));
    assert_eq!(
        replacements(&helper, "/storage "),
        ["show", "wipe", "repair"]
    );
    assert_eq!(replacements(&helper, "/storage show al"), ["Alice"]);
    assert_eq!(replacements(&helper, "/storage WIPE "), ["Alice"]);
    assert!(replacements(&helper, "/storage repair ").is_empty());
    assert!(replacements(&helper, "/storage unknown ").is_empty());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn completion_keeps_legacy_config_permissions_and_secrets_distinct() {
    let (server, _shutdown) = test_server().await;
    server.permissions.get_or_create_group("Builders");
    server.permissions.get_or_create_user("User-A");
    let helper = ConsoleHelper::new(server.clone());
    assert_eq!(replacements(&helper, "/st"), ["/status", "/storage"]);
    assert_eq!(replacements(&helper, "/status w"), ["watch"]);
    assert_eq!(replacements(&helper, "/config get ServerN"), ["ServerName"]);
    assert_eq!(
        replacements(&helper, "/config EnableConsole "),
        ["true", "false"]
    );
    assert_eq!(
        replacements(&helper, "/config SET EnableConsole f"),
        ["false"]
    );
    assert_eq!(
        replacements(&helper, "/config set BasisUserRestrictionMode a"),
        ["AllowList"]
    );
    let (_, fields) = complete(&helper, "/config get Passw");
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].display, "Password  = <redacted>");
    assert!(replacements(&helper, "/config Password ").is_empty());
    assert!(replacements(&helper, "/config set PASSWORD ").is_empty());
    assert_eq!(
        replacements(&helper, "/perm user node remove Us"),
        ["User-A"]
    );
    assert_eq!(
        replacements(&helper, "/perm user group add User-A Bu"),
        ["Builders"]
    );
    assert_eq!(
        replacements(&helper, "/perm group parent remove admin Bu"),
        ["Builders"]
    );
    assert_eq!(
        replacements(&helper, "/perm check User-A -basis.command.h"),
        ["-basis.command.help"]
    );
    for prefix in ["/perm path set", "/perm load from", "/PERM SAVE TO"] {
        assert_eq!(
            replacements(&helper, &format!("{prefix} Cargo.t")),
            ["Cargo.toml"]
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn repl_dispatch_updates_live_values_and_direct_permissions() {
    let (server, _shutdown) = test_server().await;
    let mut console = Console {
        server: server.clone(),
        config_path: PathBuf::new(),
        config_dirty: false,
        runtime: tokio::runtime::Handle::current(),
        running: Arc::new(AtomicBool::new(true)),
        terminal_view: Arc::new(terminal_guard::LiveViewCoordinator::new()),
    };
    tokio::task::spawn_blocking(move || {
        console.dispatch("/config set MissingField something");
        assert!(!console.config_dirty);
        console.dispatch("/config set ServerName Test Room");
        assert!(console.config_dirty);
        assert_eq!(console.server.config.read().server_name, "Test Room");
        console.dispatch("/config ServerName Second Room");
        assert_eq!(console.server.config.read().server_name, "Second Room");
        console.dispatch("/perm user group add User-A Builders");
        console.dispatch("/perm group node add Builders basis.example");
        assert!(console.server.permissions.has("user-a", "basis.example"));
        console.dispatch("/perm user node add User-A -basis.example");
        assert!(!console.server.permissions.has("user-a", "basis.example"));
        console.dispatch("/perm user node remove USER-A -BASIS.EXAMPLE");
        assert!(console.server.permissions.has("user-a", "basis.example"));
        console.dispatch("/perm user group remove USER-A Builders");
        assert!(!console.server.permissions.has("user-a", "basis.example"));
        console.dispatch("/shutdown");
        assert!(!console.running.load(Ordering::SeqCst));
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
}
