use anyhow::{ensure, Context, Result};
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .with_context(|| format!("running git {}", args[0]))?;
    ensure!(
        output.status.success(),
        "git {} failed: {}",
        args[0],
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8(output.stdout)?)
}

fn default_branch(refs: &str) -> Option<&str> {
    let mut heads = Vec::new();
    for line in refs.lines() {
        let Some((target, name)) = line.split_once('\t') else {
            continue;
        };
        if name == "HEAD" {
            if let Some(branch) = target
                .strip_prefix("ref: refs/heads/")
                .filter(|s| !s.is_empty())
            {
                return Some(branch);
            }
        } else if let Some(branch) = name.strip_prefix("refs/heads/").filter(|s| !s.is_empty()) {
            heads.push(branch);
        }
    }
    // Some servers don't advertise a symbolic HEAD. Preserve the previous preference order.
    ["main", "master", "developer"]
        .into_iter()
        .find(|branch| heads.contains(branch))
        .or_else(|| heads.first().copied())
}

/// Materialize only the source files being compared, in a private directory per run.
pub(super) fn checkout(repo: &str, requested: Option<&str>, paths: &[&str]) -> Result<TempDir> {
    let cwd = std::env::current_dir()?;
    let refs;
    let branch = if let Some(branch) = requested {
        branch
    } else {
        refs = git(
            &cwd,
            &["ls-remote", "--symref", "--", repo, "HEAD", "refs/heads/*"],
        )?;
        default_branch(&refs).context("repository did not advertise any branches")?
    };
    println!("Source: {repo} (branch: {branch})");

    // Resolve local refs in the source repository so detached revisions, nested branches
    // and relative repository paths work even after changing to the temporary directory.
    let path = Path::new(repo);
    let local_repo;
    let commit;
    let (url, target) = if path.exists() {
        local_repo = std::path::absolute(path)?;
        commit = git(
            path,
            &[
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{branch}^{{commit}}"),
            ],
        )?;
        (
            local_repo.to_str().context("invalid repository path")?,
            commit.trim(),
        )
    } else {
        (repo, branch)
    };
    let dir = tempfile::Builder::new().prefix("basis-sync-").tempdir()?;
    git(dir.path(), &["init", "--quiet"])?;
    git(dir.path(), &["remote", "add", "--", "origin", url])?;
    git(
        dir.path(),
        &[
            "fetch",
            "--depth=1",
            "--no-tags",
            "--filter=blob:none",
            "--",
            "origin",
            target,
        ],
    )?;
    // A sparse tree checkout prefetches the selected blobs from a filtering remote.
    // A path-only restore can instead fail on the missing objects in a fresh repository.
    let mut sparse = vec!["sparse-checkout", "set", "--no-cone", "--"];
    sparse.extend_from_slice(paths);
    git(dir.path(), &sparse)?;
    git(dir.path(), &["checkout", "--detach", "FETCH_HEAD"])?;
    println!(
        "Revision: {}",
        git(dir.path(), &["rev-parse", "HEAD"])?.trim()
    );
    Ok(dir)
}

pub(super) fn workspace(path: &Path) -> Result<PathBuf> {
    [path.to_owned(), path.join("BasisRustServer")]
        .into_iter()
        .find(|dir| dir.join("crates/basis-protocol/src").is_dir())
        .with_context(|| format!("no BasisRustServer workspace at {}", path.display()))
}

pub(super) fn detect_workspace() -> Result<PathBuf> {
    std::env::current_dir()?
        .ancestors()
        .find_map(|dir| workspace(dir).ok())
        .context("could not locate BasisRustServer, specify --rust-source")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbolic_head_takes_precedence_over_conventional_branch_names() {
        let refs = "ref: refs/heads/team/release\tHEAD\nabc\tHEAD\n111\trefs/heads/main\n";
        assert_eq!(default_branch(refs), Some("team/release"));
    }

    #[test]
    fn fallback_reads_ref_column_and_preserves_slashes() {
        let refs = "aaa\tHEAD\nbbb\trefs/tags/v1\nccc\trefs/heads/topic/nested\n";
        assert_eq!(default_branch(refs), Some("topic/nested"));
        assert_eq!(
            default_branch(&format!("{refs}ddd\trefs/heads/main\n")),
            Some("main")
        );
        assert_eq!(default_branch("aaa\tHEAD\nbbb\trefs/tags/only\n"), None);
    }
}
