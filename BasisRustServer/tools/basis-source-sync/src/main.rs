mod source;

use anyhow::{ensure, Context, Result};
use clap::Parser;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Check Basis C# source drift against BasisRustServer using git as source of truth"
)]
struct Args {
    /// Git repo URL for the C# source (default: https://github.com/BasisVR/Basis/)
    #[arg(long, default_value = "https://github.com/BasisVR/Basis/")]
    repo: String,

    /// Branch to check (auto-detected from repo if not specified)
    #[arg(long)]
    branch: Option<String>,

    /// Check the default branch of an alternative Rust repository
    #[arg(long, conflicts_with = "rust_source")]
    rust_repo: Option<String>,

    /// Path to the Rust repository or server workspace (default: discover from cwd)
    #[arg(long)]
    rust_source: Option<PathBuf>,
}

#[derive(Debug)]
struct Finding {
    severity: &'static str,
    message: String,
}

fn main() -> Result<ExitCode> {
    let args = Args::parse();
    let csharp = source::checkout(
        &args.repo,
        args.branch.as_deref(),
        &[
            "/Basis Server/BasisNetworkCore/Protocol/",
            "/Basis Server/BasisNetworkCore/Configuration/",
            "/Basis Server/BasisNetworkServer/Security/",
        ],
    )?;
    let rust_repo = args
        .rust_repo
        .as_deref()
        .map(|repo| {
            source::checkout(
                repo,
                None,
                &[
                    "/crates/basis-protocol/src/",
                    "/BasisRustServer/crates/basis-protocol/src/",
                    "/crates/basis-server-config/src/",
                    "/BasisRustServer/crates/basis-server-config/src/",
                ],
            )
        })
        .transpose()?;
    let rust_source = if let Some(repo) = &rust_repo {
        source::workspace(repo.path())?
    } else if let Some(path) = &args.rust_source {
        source::workspace(path)?
    } else {
        source::detect_workspace()?
    };

    let mut findings = Vec::new();
    check_version(csharp.path(), &rust_source, &mut findings)?;
    check_channels(csharp.path(), &rust_source, &mut findings)?;
    check_permission_nodes(csharp.path(), &rust_source, &mut findings)?;
    check_config_fields(csharp.path(), &rust_source, &mut findings)?;

    if findings.is_empty() {
        println!("PASS: no drift detected for checked constants.");
        Ok(ExitCode::SUCCESS)
    } else {
        println!("FAIL: drift detected.");
        for finding in &findings {
            println!("[{}] {}", finding.severity, finding.message);
        }
        Ok(ExitCode::FAILURE)
    }
}

fn check_version(temp_dir: &Path, rust_source: &Path, findings: &mut Vec<Finding>) -> Result<()> {
    let csharp = fs::read_to_string(
        temp_dir
            .join("Basis Server")
            .join("BasisNetworkCore")
            .join("Protocol")
            .join("BasisNetworkVersion.cs"),
    )
    .context("reading BasisNetworkVersion.cs from cloned branch")?;
    let rust = fs::read_to_string(
        rust_source
            .join("crates")
            .join("basis-protocol")
            .join("src")
            .join("version.rs"),
    )
    .context("reading Rust version.rs")?;

    let csharp_version = version(&csharp, "ServerVersion").context("reading C# ServerVersion")?;
    let rust_version =
        version(&rust, "SERVER_VERSION: u16").context("reading Rust SERVER_VERSION")?;

    if csharp_version != rust_version {
        findings.push(Finding {
            severity: "ERROR",
            message: format!("protocol version mismatch: C#={csharp_version}, Rust={rust_version}"),
        });
    }
    Ok(())
}

fn check_channels(temp_dir: &Path, rust_source: &Path, findings: &mut Vec<Finding>) -> Result<()> {
    let csharp = fs::read_to_string(
        temp_dir
            .join("Basis Server")
            .join("BasisNetworkCore")
            .join("Protocol")
            .join("BasisNetworkCommons.cs"),
    )
    .context("reading BasisNetworkCommons.cs from cloned branch")?;
    let rust = fs::read_to_string(
        rust_source
            .join("crates")
            .join("basis-protocol")
            .join("src")
            .join("channels.rs"),
    )
    .context("reading Rust channels.rs")?;

    let csharp_consts = extract_csharp_byte_consts(&csharp);
    ensure!(
        !csharp_consts.is_empty(),
        "no C# byte constants found in BasisNetworkCommons.cs"
    );
    let rust_consts = extract_rust_u8_consts(&rust);
    for (name, value) in csharp_consts {
        let rust_name = csharp_name_to_rust(&name);
        match rust_consts.get(&rust_name) {
            Some(rust_value) if *rust_value == value => {}
            Some(rust_value) => findings.push(Finding {
                severity: "ERROR",
                message: format!(
                    "changed protocol constant: C# {name}={value}, Rust {rust_name}={rust_value}"
                ),
            }),
            None => findings.push(Finding {
                severity: "ERROR",
                message: format!(
                    "missing protocol constant: C# {name}={value} expected Rust `{rust_name}`"
                ),
            }),
        }
    }
    Ok(())
}

fn check_permission_nodes(
    temp_dir: &Path,
    rust_source: &Path,
    findings: &mut Vec<Finding>,
) -> Result<()> {
    // BasisVR a7bef0d507 keeps node literals in PermNodes. Also check the older manager layout.
    let mut nodes = BTreeSet::new();
    for file in [
        "BasisNetworkCore/Protocol/PermNodes.cs",
        "BasisNetworkServer/Security/PermissionManager.cs",
    ] {
        let path = temp_dir.join("Basis Server").join(file);
        if path.try_exists()? {
            let csharp = fs::read_to_string(&path).with_context(|| format!("reading {file}"))?;
            nodes.extend(
                extract_csharp_string_consts(&csharp)
                    .into_iter()
                    .filter(|value| value.starts_with("basis.")),
            );
        }
    }
    ensure!(
        !nodes.is_empty(),
        "no C# permission nodes found in PermNodes.cs or PermissionManager.cs"
    );
    let rust = fs::read_to_string(
        rust_source
            .join("crates")
            .join("basis-protocol")
            .join("src")
            .join("permissions.rs"),
    )
    .context("reading Rust permissions.rs")?;

    for value in nodes {
        if !rust.contains(&format!("\"{value}\"")) {
            findings.push(Finding {
                severity: "ERROR",
                message: format!("missing permission node in Rust: {value}"),
            });
        }
    }
    Ok(())
}

fn check_config_fields(
    temp_dir: &Path,
    rust_source: &Path,
    findings: &mut Vec<Finding>,
) -> Result<()> {
    let csharp = fs::read_to_string(
        temp_dir
            .join("Basis Server")
            .join("BasisNetworkCore")
            .join("Configuration")
            .join("BasisServerConfiguration.cs"),
    )
    .context("reading BasisServerConfiguration.cs from cloned branch")?;
    let crates = rust_source.join("crates");
    let current = crates.join("basis-server-config/src/lib.rs");
    let rust = match fs::read_to_string(&current) {
        // Older revisions kept the XML schema in the shared protocol crate.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::read_to_string(crates.join("basis-protocol/src/config.rs"))
                .context("reading Rust server configuration from current or legacy layout")?
        }
        result => result.with_context(|| format!("reading {}", current.display()))?,
    };

    let fields = extract_public_config_fields(&csharp);
    ensure!(
        !fields.is_empty(),
        "no C# fields found in BasisServerConfiguration.cs"
    );
    // Accept both struct fields and field declarations inside the config macro.
    let rust_fields: HashSet<_> = rust
        .lines()
        .filter_map(|line| line.trim_start().split_once(':'))
        .map(|(name, _)| name.strip_prefix("pub ").unwrap_or(name).trim_end())
        .collect();
    for field in fields {
        let snake = csharp_config_field_to_rust(&field);
        if !rust_fields.contains(snake.as_str()) {
            findings.push(Finding {
                severity: "WARN",
                message: format!("C# config field `{field}` may be missing in Rust as `{snake}`"),
            });
        }
    }
    Ok(())
}

fn csharp_config_field_to_rust(field: &str) -> String {
    match field {
        "BSRSMillisecondDefaultInterval" => "bsrsmillisecond_default_interval".to_string(),
        "BSRBaseMultiplier" => "bsrbase_multiplier".to_string(),
        "BSRSIncreaseRate" => "bsrsincrease_rate".to_string(),
        "BSRSlowestSendRate" => "bsrslowest_send_rate".to_string(),
        "EnableBSRProfiling" => "enable_bsrprofiling".to_string(),
        "BSRMaxDegreeOfParallelism" => "bsrmax_degree_of_parallelism".to_string(),
        "BSRSendPhaseBudgetPercent" => "bsrsend_phase_budget_percent".to_string(),
        "BSRMaxSliceCount" => "bsrmax_slice_count".to_string(),
        _ => pascal_to_snake(field),
    }
}

fn version(text: &str, name: &str) -> Option<u16> {
    text.lines().find_map(|line| {
        let (decl, value) = line
            .split_once("//")
            .map_or(line, |(code, _)| code)
            .split_once('=')?;
        let prefix = decl.trim_end().strip_suffix(name)?;
        if !prefix.is_empty() && !prefix.ends_with(char::is_whitespace) {
            return None;
        }
        value.trim().trim_end_matches(';').trim().parse().ok()
    })
}

fn parse_u8_literal(value: &str) -> Option<u8> {
    let value = value.trim().trim_end_matches(';').trim();
    if let Some(hex) = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
    {
        u8::from_str_radix(hex, 16).ok()
    } else {
        value.parse::<u8>().ok()
    }
}

fn extract_csharp_byte_consts(text: &str) -> BTreeMap<String, u8> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let line = line.split("//").next().unwrap_or_default().trim();
        let Some(rest) = line.strip_prefix("public const byte ") else {
            continue;
        };
        if let Some((name, value)) = rest.split_once('=') {
            if let Some(value) = parse_u8_literal(value) {
                out.insert(name.trim().to_string(), value);
            }
        }
    }
    out
}

fn extract_rust_u8_consts(text: &str) -> BTreeMap<String, u8> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let line = line.split("//").next().unwrap_or_default().trim();
        let Some(rest) = line.strip_prefix("pub const ") else {
            continue;
        };
        let Some((name_and_type, value)) = rest.split_once('=') else {
            continue;
        };
        let Some((name, ty)) = name_and_type.split_once(':') else {
            continue;
        };
        if ty.trim() != "u8" {
            continue;
        }
        if let Some(value) = parse_u8_literal(value) {
            out.insert(name.trim().to_string(), value);
        }
    }
    out
}

fn extract_csharp_string_consts(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.split("//").next().unwrap_or_default().trim();
        let Some(rest) = line.strip_prefix("public const string ") else {
            continue;
        };
        if let Some((_name, value)) = rest.split_once('=') {
            let value = value.trim().trim_end_matches(';').trim().trim_matches('"');
            out.push(value.to_string());
        }
    }
    out
}

fn extract_public_config_fields(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in text.lines() {
        // Ignore calls in field initializers (e.g. ServerUUID = Guid.NewGuid().ToString(...)).
        let line = line.split(['=', '/']).next().unwrap_or_default().trim();
        if !line.starts_with("public ")
            || line.starts_with("public const ")
            || line.contains('(')
            || line.contains(" class ")
        {
            continue;
        }
        let parts: Vec<_> = line.split_whitespace().collect();
        if parts.len() >= 3 {
            out.push(parts[2].trim_end_matches(';').to_string());
        }
    }
    out
}

fn csharp_name_to_rust(name: &str) -> String {
    for (prefix, rust_prefix) in [
        ("EventType_", "EVENT_TYPE_"),
        ("P2PSub_", "P2P_SUB_"),
        ("ContentShareSub_", "CONTENT_SHARE_SUB_"),
        ("RegistrySub_", "REGISTRY_SUB_"),
        ("JiggleGrabOp_", "JIGGLE_GRAB_OP_"),
        ("RejectKind_", "REJECT_KIND_"),
    ] {
        if let Some(rest) = name.strip_prefix(prefix) {
            return format!(
                "{rust_prefix}{}",
                pascal_to_snake(rest).to_ascii_uppercase()
            );
        }
    }
    let name = name.strip_suffix("Channel").unwrap_or(name);
    match name {
        "AnnounceVoice" => "SHOUT_VOICE".to_string(),
        "metaData" => "META_DATA".to_string(),
        "netIDAssign" => "NET_ID_ASSIGN".to_string(),
        "NetIDAssigns" => "NET_ID_ASSIGNS".to_string(),
        _ => pascal_to_snake(name).to_ascii_uppercase(),
    }
}

fn pascal_to_snake(name: &str) -> String {
    let normalized = name
        .replace("IPv", "Ipv")
        .replace("PIP", "Pip")
        .replace("UUID", "Uuid")
        .replace("ID", "Id");
    let mut out = String::new();
    let chars: Vec<_> = normalized.chars().collect();
    for (idx, ch) in chars.iter().enumerate() {
        if ch.is_ascii_uppercase()
            && idx > 0
            && (chars[idx - 1].is_ascii_lowercase()
                || chars
                    .get(idx + 1)
                    .is_some_and(|next| next.is_ascii_lowercase()))
        {
            out.push('_');
        }
        out.push(ch.to_ascii_lowercase());
    }
    out
}
