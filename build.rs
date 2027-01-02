//! Collect build provenance and locked dependency versions for the binary and its metrics.

use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=Cargo.lock");
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap_or_default());
    let version = env::var("CARGO_PKG_VERSION").unwrap_or_default();
    let long_version = match packaged_commit(&manifest_dir)
        .map(|sha| (sha, None))
        .or_else(|| git_commit(&manifest_dir))
    {
        Some((sha, Some(date))) => format!("{version} ({} {date})", short(&sha)),
        Some((sha, None)) => format!("{version} ({})", short(&sha)),
        None => version,
    };
    println!("cargo:rustc-env=DBPULSE_LONG_VERSION={long_version}");

    println!(
        "cargo:rustc-env=DBPULSE_TARGET={}",
        env::var("TARGET").unwrap_or_default()
    );
    // Cargo emits one name/version pair per package. Avoid claiming a version
    // when embedding as a library without the binary's lockfile.
    let lock = fs::read_to_string("Cargo.lock").unwrap_or_default();
    for name in ["sqlx", "redis", "rustls", "tokio", "aws-lc-rs"] {
        let key = format!("name = \"{name}\"");
        let mut versions = lock
            .lines()
            .zip(lock.lines().skip(1))
            .filter(|(line, _)| *line == key)
            .filter_map(|(_, value)| value.strip_prefix("version = \"")?.strip_suffix('"'));
        let version = match (versions.next(), versions.next()) {
            (Some(version), None) => version,
            _ => "unknown",
        };
        println!(
            "cargo:rustc-env=DBPULSE_{}_VERSION={version}",
            name.replace('-', "_").to_uppercase()
        );
    }
}

/// Cargo packages record the originating commit, without the commit date.
fn packaged_commit(manifest_dir: &Path) -> Option<String> {
    let path = manifest_dir.join(".cargo_vcs_info.json");
    let info = fs::read_to_string(&path).ok()?;
    rerun_if_changed(&path);
    let (_, rest) = info.split_once("\"sha1\"")?;
    let (_, rest) = rest.split_once('"')?;
    let (sha, _) = rest.split_once('"')?;
    is_commit_id(sha).then(|| sha.to_string())
}

fn git_commit(manifest_dir: &Path) -> Option<(String, Option<String>)> {
    let top_level = git(manifest_dir, &["rev-parse", "--show-toplevel"])?;
    if fs::canonicalize(top_level).ok()? != fs::canonicalize(manifest_dir).ok()? {
        return None;
    }

    watch_head(manifest_dir);
    let line = git(
        manifest_dir,
        &[
            "log",
            "-1",
            "--no-show-signature",
            "--date=short",
            "--format=%H %cd",
            "HEAD",
        ],
    )?;
    let (sha, date) = line.split_once(' ')?;
    is_commit_id(sha).then(|| (sha.to_string(), is_date(date).then(|| date.to_string())))
}

/// Track commit changes on branches and detached checkouts, including worktrees.
fn watch_head(manifest_dir: &Path) {
    let git_path = |name: &str| {
        git(manifest_dir, &["rev-parse", "--git-path", name]).map(|path| manifest_dir.join(path))
    };
    for name in ["HEAD", "packed-refs", "reftable/tables.list"] {
        if let Some(path) = git_path(name).filter(|path| path.exists()) {
            rerun_if_changed(&path);
        }
    }

    let Some(branch) = git(manifest_dir, &["symbolic-ref", "-q", "HEAD"]) else {
        return;
    };
    let (Some(ref_path), Some(refs_root)) = (git_path(&branch), git_path("refs")) else {
        return;
    };
    // A packed branch gets a loose ref on its next commit. Watch the nearest
    // existing parent, stopping at refs/ so index changes don't cause rebuilds.
    for path in ref_path.ancestors() {
        if path.exists() {
            rerun_if_changed(path);
            break;
        }
        if path == refs_root {
            break;
        }
    }
}

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    let text = text.trim();
    (output.status.success() && !text.is_empty()).then(|| text.to_string())
}

fn short(sha: &str) -> &str {
    sha.get(..9).unwrap_or(sha)
}

fn is_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn is_date(value: &str) -> bool {
    matches!(
        value.as_bytes(),
        [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2]
            if [y1, y2, y3, y4, m1, m2, d1, d2].iter().all(|byte| byte.is_ascii_digit())
    )
}

fn rerun_if_changed(path: &Path) {
    println!("cargo:rerun-if-changed={}", path.display());
}
