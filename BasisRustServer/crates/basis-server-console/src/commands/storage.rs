use super::{command, Action::Storage, Argument::User, Command};
use basis_server_core::{ServerState, StorageAdminAction};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Op {
    Statistics,
    Show,
    Wipe,
    Repair,
}

pub(super) const COMMANDS: &[Command] = &[
    command(
        "show",
        "List scopes, keys and sizes without values.",
        Storage(Op::Show),
    )
    .args(&[User]),
    command(
        "wipe",
        "Delete all stored data for a player.",
        Storage(Op::Wipe),
    )
    .args(&[User]),
    command(
        "repair",
        "Rebuild SQL storage accounting and remove empty records.",
        Storage(Op::Repair),
    ),
];

pub(super) fn handle(
    server: &ServerState,
    runtime: &tokio::runtime::Handle,
    op: Op,
    args: &[&str],
) {
    let Some(action) = parse_action(op, args) else {
        println!("Usage: /storage");
        super::print_help("/storage ", COMMANDS);
        return;
    };
    let mutating = matches!(
        action,
        StorageAdminAction::Wipe(_) | StorageAdminAction::RepairAccounting
    );
    let result = runtime.block_on(async {
        let operation = server.storage_admin(action);
        if mutating {
            Ok(operation.await)
        } else {
            tokio::time::timeout(Duration::from_secs(10), operation).await
        }
    });
    match result {
        Ok(Ok(reply)) => println!("{reply}"),
        Ok(Err(error)) => println!("Storage command failed: {error}"),
        Err(_) => {
            println!("Storage command timed out; an operation already started may still complete.")
        }
    }
}

fn parse_action(op: Op, args: &[&str]) -> Option<StorageAdminAction> {
    match (op, args) {
        (Op::Statistics, []) => Some(StorageAdminAction::Statistics),
        (Op::Repair, []) => Some(StorageAdminAction::RepairAccounting),
        (Op::Show | Op::Wipe, [owner]) if !owner.is_empty() && owner.len() <= 4096 => {
            if op == Op::Show {
                Some(StorageAdminAction::Inspect((*owner).into()))
            } else {
                Some(StorageAdminAction::Wipe((*owner).into()))
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Option<StorageAdminAction> {
        let mut words = vec!["/storage"];
        words.extend_from_slice(args);
        let (command, rest) = super::super::resolve(&words)?;
        let Storage(op) = command.action else {
            return None;
        };
        parse_action(op, rest)
    }

    #[test]
    fn storage_commands_require_explicit_account_and_valid_syntax() {
        assert_eq!(parse(&[]), Some(StorageAdminAction::Statistics));
        assert_eq!(
            parse(&["repair"]),
            Some(StorageAdminAction::RepairAccounting)
        );
        assert_eq!(
            parse(&["SHOW", "did:key:alice"]),
            Some(StorageAdminAction::Inspect("did:key:alice".into()))
        );
        assert_eq!(
            parse(&["wipe", "did:key:alice"]),
            Some(StorageAdminAction::Wipe("did:key:alice".into()))
        );
        assert_eq!(parse(&["wipe", &"a".repeat(4097)]), None);
        for args in [
            vec!["repair", "alice"],
            vec!["show"],
            vec!["wipe"],
            vec!["wipe", ""],
            vec!["wipe", "alice", "extra"],
            vec!["unknown", "alice"],
        ] {
            assert_eq!(parse(&args), None);
        }
    }
}
