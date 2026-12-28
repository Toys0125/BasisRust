use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Source Sync Test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn write(repo: &Path, file: &str, text: &str) {
    let path = repo.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    git(repo, &["init", "-b", "release/nested"]);
    write(
        repo,
        "Basis Server/BasisNetworkCore/Protocol/BasisNetworkVersion.cs",
        "public const ushort ServerVersion = 56; // Current",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Protocol/BasisNetworkCommons.cs",
        "public const byte VoiceChannel = 0x03; // Voice\npublic const byte P2PSub_Accept = 1;",
    );
    write(
        repo,
        "Basis Server/BasisNetworkServer/Security/PermissionManager.cs",
        "public const string Help = \"basis.command.help\";",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Configuration/BasisServerConfiguration.cs",
        "public string ServerUUID = \"\";\npublic bool EnableBSRProfiling;",
    );
    let rust = repo.join("BasisRustServer/crates/basis-protocol/src");
    write(&rust, "version.rs", "pub const SERVER_VERSION: u16 = 56;");
    write(
        &rust,
        "channels.rs",
        "pub const VOICE: u8 = 3;\npub const P2P_SUB_ACCEPT: u8 = 1;",
    );
    write(
        &rust,
        "permissions.rs",
        "pub const HELP: &str = \"basis.command.help\";",
    );
    write(
        repo,
        "BasisRustServer/crates/basis-server-config/src/lib.rs",
        "server_uuid: String = String::new() => \"ServerUuid\", StartupOnly;\nenable_bsrprofiling: bool = false => \"EnableBSRProfiling\", Live;",
    );
    git(repo, &["add", "."]);
    git(repo, &["commit", "--no-gpg-sign", "-m", "matching sources"]);
    dir
}

fn check(repo: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_basis-source-sync"))
        .current_dir(repo)
        .args(["--repo", "."])
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn nested_default_branch_exact_revision_and_alternate_rust_repo() {
    let dir = fixture();
    let repo = dir.path();
    let revision = git(repo, &["rev-parse", "HEAD"]);
    git(repo, &["branch", "main"]);
    let output = check(repo, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("branch: release/nested"), "{stdout}");
    assert!(
        stdout.contains(&format!("Revision: {revision}")),
        "{stdout}"
    );
    assert!(stdout.contains("PASS:"), "{stdout}");

    // Committed Rust and C# sources must be independent of edits to the working copy.
    write(
        repo,
        "BasisRustServer/crates/basis-protocol/src/version.rs",
        "broken",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Protocol/BasisNetworkVersion.cs",
        "broken",
    );
    git(repo, &["add", "Basis Server"]);
    git(repo, &["commit", "--no-gpg-sign", "-m", "different HEAD"]);
    let output = check(repo, &["--branch", &revision, "--rust-repo", "."]);
    assert!(output.status.success(), "{output:?}");
}

#[test]
fn filtering_remote_can_supply_omitted_blobs_for_both_repositories() {
    let dir = fixture();
    let repo = dir.path();
    // Local Git normally ignores --filter. Exercise the same lazy fetch used by hosting services.
    git(repo, &["config", "uploadpack.allowFilter", "true"]);
    let output = check(repo, &["--rust-repo", "."]);
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("PASS:"));
}

#[test]
fn protocol_permission_registry_and_initialized_fields_are_checked() {
    let dir = fixture();
    let repo = dir.path();
    // BasisVR a7bef0d507 defines the constants in Protocol and refers to them from Security.
    write(
        repo,
        "Basis Server/BasisNetworkServer/Security/PermissionManager.cs",
        "private static readonly string[] DefaultGroupNodes = { PermNodes.help };",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Protocol/PermNodes.cs",
        "public const string help = \"basis.command.help\";",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Protocol/BasisNetworkCommons.cs",
        "public const byte AnnounceVoiceChannel = 4;",
    );
    write(
        repo,
        "Basis Server/BasisNetworkCore/Configuration/BasisServerConfiguration.cs",
        "public string ServerUUID = Guid.NewGuid().ToString(\"N\");\npublic void Save() {}",
    );
    git(repo, &["add", "Basis Server"]);
    git(
        repo,
        &["commit", "--no-gpg-sign", "-m", "protocol registry"],
    );
    let rust = repo.join("BasisRustServer/crates/basis-protocol/src");
    write(&rust, "channels.rs", "pub const SHOUT_VOICE: u8 = 4;");
    let output = check(repo, &[]);
    assert!(output.status.success(), "{output:?}");

    write(&rust, "channels.rs", "pub const SHOUT_VOICE: u8 = 5;");
    write(&rust, "permissions.rs", "");
    write(
        repo,
        "BasisRustServer/crates/basis-server-config/src/lib.rs",
        "",
    );
    let output = check(repo, &[]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("missing permission node in Rust: basis.command.help"),
        "{stdout}"
    );
    assert!(
        stdout.contains("AnnounceVoiceChannel=4, Rust SHOUT_VOICE=5"),
        "{stdout}"
    );
    assert!(stdout.contains("ServerUUID"), "{stdout}");
}

#[test]
fn failures_cover_every_check_and_warnings_alone_fail() {
    let dir = fixture();
    let repo = dir.path();
    let rust = repo.join("BasisRustServer/crates/basis-protocol/src");
    write(
        repo,
        "BasisRustServer/crates/basis-server-config/src/lib.rs",
        "pub server_uuid: String,",
    );
    let output = check(repo, &["--rust-source", "BasisRustServer"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("[WARN] C# config field ") && stdout.contains("EnableBSRProfiling"),
        "{stdout}"
    );
    assert!(!stdout.contains("[ERROR]"), "{stdout}");

    write(&rust, "version.rs", "pub const SERVER_VERSION: u16 = 55;");
    write(&rust, "channels.rs", "pub const VOICE: u8 = 4;");
    write(
        &rust,
        "permissions.rs",
        "pub const HELP_MORE: &str = \"basis.command.help.more\";",
    );
    let output = check(repo, &["--rust-source", "."]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    for message in [
        "FAIL:",
        "version mismatch",
        "changed protocol constant",
        "missing protocol constant",
        "missing permission node",
        "C# config field",
    ] {
        assert!(stdout.contains(message), "{stdout}");
    }
}

#[test]
fn missing_refs_and_unreadable_versions_cannot_pass() {
    let dir = fixture();
    let repo = dir.path();
    write(
        repo,
        "BasisRustServer/crates/basis-protocol/src/version.rs",
        "pub const SERVER_VERSION: u16 = invalid;\npub const LEGACY_SERVER_VERSION: u16 = 56;",
    );
    for args in [&["--branch", "missing"][..], &[]] {
        let output = check(repo, args);
        assert!(!output.status.success(), "{output:?}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("PASS:"));
        assert!(!output.stderr.is_empty(), "{output:?}");
    }
}

#[test]
fn older_repositories_can_still_supply_protocol_config() {
    let dir = fixture();
    let repo = dir.path();
    std::fs::remove_file(repo.join("BasisRustServer/crates/basis-server-config/src/lib.rs"))
        .unwrap();
    write(
        repo,
        "BasisRustServer/crates/basis-protocol/src/config.rs",
        "pub server_uuid: String,\npub enable_bsrprofiling: bool,",
    );
    git(repo, &["add", "BasisRustServer"]);
    git(
        repo,
        &["commit", "--no-gpg-sign", "-m", "legacy server config"],
    );
    let output = check(repo, &["--rust-repo", "."]);
    assert!(output.status.success(), "{output:?}");
}
