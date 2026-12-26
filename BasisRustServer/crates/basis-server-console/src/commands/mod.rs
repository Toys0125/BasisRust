//! One command tree for the REPL, help text, and context-sensitive completion.
mod config;
mod perm;
mod storage;
#[cfg(test)]
mod tests;

use crate::completion::ConsoleHelper;
use crate::{live_status, terminal_guard};
use basis_server_core::ServerState;
use rustyline::{
    error::ReadlineError, history::DefaultHistory, CompletionType, Config as LineEditorConfig,
    Editor,
};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Argument {
    Field,
    Value,
    User,
    NewUser,
    Group,
    NewGroup,
    Parent,
    Node,
    Path,
}

impl Argument {
    fn label(self) -> &'static str {
        match self {
            Self::Field => "<field>",
            Self::Value => "<value>",
            Self::User | Self::NewUser => "<uuid>",
            Self::Group => "<group>",
            Self::NewGroup => "<name>",
            Self::Parent => "<parent>",
            Self::Node => "<node>",
            Self::Path => "<path>",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Players,
    Status,
    Live,
    Verbose,
    Config(config::Op),
    Perm(perm::Op),
    Storage(storage::Op),
    Help,
    Clear,
    Shutdown,
}

pub(crate) struct Command {
    pub name: &'static str,
    pub description: &'static str,
    pub children: &'static [Command],
    pub arguments: &'static [Argument],
    action: Action,
}

const fn command(name: &'static str, description: &'static str, action: Action) -> Command {
    Command {
        name,
        description,
        children: &[],
        arguments: &[],
        action,
    }
}

impl Command {
    const fn children(mut self, children: &'static [Self]) -> Self {
        self.children = children;
        self
    }

    const fn args(mut self, arguments: &'static [Argument]) -> Self {
        self.arguments = arguments;
        self
    }
}

pub(crate) const COMMANDS: &[Command] = &[
    command("/players", "List connected players.", Action::Players),
    command("/status", "Show current server status.", Action::Status).children(&[
        command(
            "live",
            "Refresh status continuously. Press v for verbose, q to quit.",
            Action::Live,
        ),
        command("watch", "Alias for live.", Action::Live),
        command(
            "verbose",
            "Show detailed counters when HealthIncludeExtendedMetrics is enabled.",
            Action::Verbose,
        ),
        command("-v", "Alias for verbose.", Action::Verbose),
    ]),
    command(
        "/config",
        "List settings or read and edit a field.",
        Action::Config(config::Op::Legacy),
    )
    .children(config::COMMANDS)
    .args(&[Argument::Field, Argument::Value]),
    command(
        "/perm",
        "Manage permissions. Use /perm help for details.",
        Action::Perm(perm::Op::Help),
    )
    .children(perm::COMMANDS),
    command(
        "/storage",
        "Show player storage statistics.",
        Action::Storage(storage::Op::Statistics),
    )
    .children(storage::COMMANDS),
    command("/help", "Show available commands.", Action::Help),
    command("/clear", "Clear the console.", Action::Clear),
    command("/shutdown", "Stop the server.", Action::Shutdown),
];

/// Match only command words. Preserve case and spelling of paths, values and identities.
pub(crate) fn resolve<'a, 'b>(words: &'a [&'b str]) -> Option<(&'static Command, &'a [&'b str])> {
    let (first, mut rest) = words.split_first()?;
    let mut current = COMMANDS
        .iter()
        .find(|cmd| cmd.name.eq_ignore_ascii_case(first))?;
    while let Some((word, tail)) = rest.split_first() {
        let Some(next) = current
            .children
            .iter()
            .find(|cmd| cmd.name.eq_ignore_ascii_case(word))
        else {
            break;
        };
        current = next;
        rest = tail;
    }
    Some((current, rest))
}

fn help_lines(prefix: &str, commands: &[Command], output: &mut Vec<String>) {
    for cmd in commands {
        let path = format!("{prefix}{}", cmd.name);
        if !matches!(cmd.action, Action::Perm(perm::Op::Category)) {
            let mut usage = path.clone();
            if cmd.action == Action::Config(config::Op::Legacy) {
                usage.push_str(" [<field> [value]]");
            } else {
                for arg in cmd.arguments {
                    usage.push(' ');
                    usage.push_str(arg.label());
                }
            }
            output.push(format!("{usage} - {}", cmd.description));
        }
        if !cmd.children.is_empty() && cmd.action != Action::Perm(perm::Op::Help) {
            help_lines(&format!("{path} "), cmd.children, output);
        }
    }
}

fn print_help(prefix: &str, commands: &[Command]) {
    let mut lines = Vec::new();
    help_lines(prefix, commands, &mut lines);
    for line in lines {
        println!("{line}");
    }
}

struct Console {
    server: ServerState,
    config_path: PathBuf,
    config_dirty: bool,
    runtime: tokio::runtime::Handle,
    running: Arc<AtomicBool>,
    terminal_view: Arc<terminal_guard::LiveViewCoordinator>,
}

impl Console {
    fn shutdown(&self) {
        if self.config_dirty {
            println!("Warning: unsaved live config changes will be lost. Use /config save to persist them.");
        }
        println!("Shutting down the server...");
        self.running.store(false, Ordering::SeqCst);
    }

    fn dispatch(&mut self, line: &str) {
        let parts: Vec<_> = line.split_whitespace().collect();
        let Some((command, args)) = resolve(&parts) else {
            println!("Unknown command. Type /help for available commands.");
            return;
        };
        match command.action {
            Action::Players => println!("{}", self.server.players_text()),
            Action::Status => println!("{}", self.server.status_text()),
            Action::Live => {
                live_status::run_live_status(&self.server, &self.running, &self.terminal_view)
            }
            Action::Verbose => println!("{}", self.server.status_text_with_detail(true)),
            Action::Config(op) => config::handle(self, op, args),
            Action::Perm(op) => perm::handle(&self.server, op, args),
            Action::Storage(op) => storage::handle(&self.server, &self.runtime, op, args),
            Action::Help => {
                println!("Available commands:");
                print_help("", COMMANDS);
            }
            Action::Clear => print!("\x1B[2J\x1B[1;1H"),
            Action::Shutdown => self.shutdown(),
        }
    }

    fn run(mut self) {
        let editor_config = LineEditorConfig::builder()
            .completion_type(CompletionType::List)
            .build();
        let Ok(mut editor) = Editor::<ConsoleHelper, DefaultHistory>::with_config(editor_config)
        else {
            println!("Failed to initialize interactive console editor.");
            return;
        };
        editor.set_helper(Some(ConsoleHelper::new(self.server.clone())));

        while self.running.load(Ordering::Relaxed) {
            let line = match editor.readline("> ") {
                Ok(line) => line,
                Err(ReadlineError::Interrupted) => {
                    self.shutdown();
                    break;
                }
                Err(ReadlineError::Eof) => break,
                Err(err) => {
                    println!("Console input error: {err}");
                    break;
                }
            };
            if !self.running.load(Ordering::Relaxed) {
                break;
            }
            let line = line.trim();
            if !line.is_empty() {
                let _ = editor.add_history_entry(line);
                self.dispatch(line);
            }
        }
    }
}

pub(crate) fn start_console_listener(
    server: ServerState,
    config_path: PathBuf,
    running: Arc<AtomicBool>,
    terminal_view: Arc<terminal_guard::LiveViewCoordinator>,
) -> thread::JoinHandle<()> {
    let console = Console {
        server,
        config_path,
        config_dirty: false,
        runtime: tokio::runtime::Handle::current(),
        running,
        terminal_view,
    };
    thread::spawn(move || console.run())
}
