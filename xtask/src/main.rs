//! `cargo run -p litchat-xtask -- dist <binary> <out-dir>`
//!
//! Copies a release binary into `out-dir` with what a stranger needs to
//! trust an unsigned download: `<name>.sha256` (sha256sum format), `<name>.json`
//! (version, git revision, target, toolchain, size, hash) and
//! `LICENSE` and `THIRD-PARTY-NOTICES.txt` (shipped crates with their licenses).

mod notices;

use anyhow::{bail, Context, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

const APP_PACKAGE: &str = "litchat-app";

#[derive(Serialize)]
struct Manifest {
    name: String,
    version: String,
    git_rev: String,
    git_dirty: bool,
    target: String,
    rustc: String,
    built_utc: String,
    size: u64,
    sha256: String,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, binary, out] if cmd == "dist" => dist(Path::new(binary), Path::new(out)),
        _ => bail!("usage: xtask dist <binary> <out-dir>"),
    }
}

fn expected_binary_name() -> &'static str {
    if cfg!(windows) {
        "litchat.exe"
    } else {
        "litchat"
    }
}

fn normalize_and_check_no_symlinks(path: &Path, role: &str) -> Result<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        normalized.push(component.as_os_str());
        if matches!(component, Component::Normal(_)) {
            match fs::symlink_metadata(&normalized) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        bail!("{role} path must not be or traverse a symlink: {}", normalized.display());
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err).with_context(|| format!("stat {role} path {}", normalized.display()));
                }
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        bail!("{role} path must not be empty");
    }
    Ok(normalized)
}

fn ensure_regular_source(path: &Path) -> Result<PathBuf> {
    let normalized = normalize_and_check_no_symlinks(path, "source binary")?;
    let meta =
        fs::symlink_metadata(&normalized).with_context(|| format!("stat source binary {}", normalized.display()))?;
    if meta.file_type().is_symlink() {
        bail!("source binary must not be a symlink: {}", normalized.display());
    }
    if !meta.file_type().is_file() {
        bail!("source binary must be a regular file: {}", normalized.display());
    }
    Ok(normalized)
}

fn ensure_safe_output_dir(dir: &Path) -> Result<PathBuf> {
    let normalized = normalize_and_check_no_symlinks(dir, "output directory")?;
    match fs::symlink_metadata(&normalized) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("output directory must not be a symlink: {}", normalized.display());
            }
            if !meta.file_type().is_dir() {
                bail!("output path is not a directory: {}", normalized.display());
            }
            Ok(normalized)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(normalized),
        Err(err) => Err(err).with_context(|| format!("stat output directory {}", normalized.display())),
    }
}

fn ensure_safe_output_path(path: &Path) -> Result<()> {
    let normalized = normalize_and_check_no_symlinks(path, "output file")?;
    match fs::symlink_metadata(&normalized) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("output file must not be a symlink: {}", normalized.display());
            }
            if !meta.file_type().is_file() {
                bail!("output path must be a regular file: {}", normalized.display());
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("stat output file {}", normalized.display())),
    }
}

fn dist(binary: &Path, out: &Path) -> Result<()> {
    let name = binary.file_name().and_then(|n| n.to_str()).context("binary has no file name")?.to_string();
    let expected = expected_binary_name();
    if name != expected {
        bail!("expected a LitChat release binary named {expected} on this platform, got {name}");
    }
    let binary = ensure_regular_source(binary)?;
    let out = ensure_safe_output_dir(out)?;
    let target = dist_target()?;
    let metadata = cargo_metadata(&target)?;
    let blocked = notices::disallowed(&metadata, APP_PACKAGE)?;
    if !blocked.is_empty() {
        bail!("crates outside the license allowlist (xtask/src/notices.rs):\n  {}", blocked.join("\n  "));
    }
    fs::create_dir_all(&out)?;
    let dest = out.join(&name);
    let sha_path = sidecar(&dest, "sha256");
    let json_path = sidecar(&dest, "json");
    let notices_path = out.join("THIRD-PARTY-NOTICES.txt");
    let license_path = out.join("LICENSE");
    for path in [&dest, &sha_path, &json_path, &notices_path, &license_path] {
        ensure_safe_output_path(path)?;
    }

    fs::copy(&binary, &dest).with_context(|| format!("copy {} -> {}", binary.display(), dest.display()))?;

    let bytes = fs::read(&dest)?;
    let sha256 = hex::encode(Sha256::digest(&bytes));
    fs::write(&sha_path, format!("{sha256}  {name}\n"))?;

    let manifest = Manifest {
        name: name.clone(),
        version: notices::package_version(&metadata, APP_PACKAGE)?,
        git_rev: git(&["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()),
        git_dirty: git(&["status", "--porcelain"]).map(|s| !s.is_empty()).unwrap_or(true),
        target,
        rustc: run("rustc", &["--version"])?,
        built_utc: chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        size: bytes.len() as u64,
        sha256: sha256.clone(),
    };
    fs::write(&json_path, serde_json::to_string_pretty(&manifest)? + "\n")?;
    fs::write(&notices_path, notices::render(&metadata, APP_PACKAGE)?)?;
    fs::write(&license_path, include_str!("../../LICENSE"))?;

    if manifest.git_dirty {
        eprintln!("warning: working tree has uncommitted changes; git_rev does not fully describe this build");
    }
    println!("{}  {sha256}  {} bytes", dest.display(), manifest.size);
    Ok(())
}

fn sidecar(path: &Path, ext: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".");
    name.push(ext);
    PathBuf::from(name)
}

fn host_target() -> Result<String> {
    run("rustc", &["-vV"])?
        .lines()
        .find_map(|l| l.strip_prefix("host: "))
        .map(str::to_string)
        .context("rustc -vV printed no host line")
}

/// The platform the dist binary was built for. Cross builds set
/// LITCHAT_DIST_TARGET so provenance stays truthful; otherwise the host
/// triple is the answer, as for every first-party build so far.
fn dist_target() -> Result<String> {
    let explicit = std::env::var("LITCHAT_DIST_TARGET").ok();
    dist_target_from(explicit.as_deref())
}

fn dist_target_from(explicit: Option<&str>) -> Result<String> {
    if let Some(target) = explicit.map(str::trim).filter(|target| !target.is_empty()) {
        return Ok(target.to_string());
    }
    host_target()
}

fn cargo_metadata(target: &str) -> Result<serde_json::Value> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let json = run(&cargo, &["metadata", "--format-version", "1", "--locked", "--filter-platform", target])?;
    Ok(serde_json::from_str(&json)?)
}

fn git(args: &[&str]) -> Result<String> {
    run("git", args)
}

fn run(program: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(program).args(args).output().with_context(|| format!("run {program}"))?;
    if !output.status.success() {
        bail!("{program} {} failed: {}", args.join(" "), String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("litchat-main-test-{}-{}-{n}", std::process::id(), label));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn rejects_wrong_platform_binary_name() {
        let tmp = TempDir::new("wrong-platform");
        let wrong_name = if cfg!(windows) { "litchat" } else { "litchat.exe" };
        let fake_bin = tmp.0.join(wrong_name);
        fs::write(&fake_bin, b"not-a-real-binary").unwrap();
        let out_dir = tmp.0.join("out");

        let err = dist(&fake_bin, &out_dir).expect_err("wrong platform binary name must fail");
        let expected = if cfg!(windows) { "litchat.exe" } else { "litchat" };
        assert!(err.to_string().contains(expected), "unexpected error: {err}");
    }

    #[test]
    fn dist_target_uses_explicit_override_and_falls_back_to_host() {
        let host = host_target().unwrap();

        // A cross build names its target so provenance stays truthful.
        assert_eq!(dist_target_from(Some("armv7-unknown-linux-gnueabihf")).unwrap(), "armv7-unknown-linux-gnueabihf");
        // Whitespace around the value is trimmed.
        assert_eq!(
            dist_target_from(Some("  armv7-unknown-linux-gnueabihf ")).unwrap(),
            "armv7-unknown-linux-gnueabihf"
        );
        // Empty or absent values fall back to the host triple.
        assert_eq!(dist_target_from(Some("   ")).unwrap(), host);
        assert_eq!(dist_target_from(None).unwrap(), host);
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_source_binary_and_symlink_destination() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new("symlink-guard");
        let real_file = tmp.0.join("real-target");
        fs::write(&real_file, b"payload").unwrap();

        let sym_bin = tmp.0.join("litchat");
        symlink(&real_file, &sym_bin).unwrap();
        let out_dir = tmp.0.join("out");

        let err = dist(&sym_bin, &out_dir).expect_err("symlink source binary must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        fs::create_dir_all(&out_dir).unwrap();
        let sym_dest = out_dir.join("litchat");
        symlink(&real_file, &sym_dest).unwrap();
        let err = ensure_safe_output_path(&sym_dest).expect_err("symlink output file must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        let sym_out_dir = tmp.0.join("sym-out");
        symlink(&out_dir, &sym_out_dir).unwrap();
        let err = ensure_safe_output_dir(&sym_out_dir).expect_err("symlink output dir must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        let regular = out_dir.join("regular.txt");
        ensure_safe_output_path(&regular).unwrap();
        fs::write(&regular, b"ok").unwrap();
        ensure_safe_output_path(&regular).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn rejects_trailing_slash_symlink_and_symlinked_parent_directories() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new("symlink-ancestors");
        let real_bin_dir = tmp.0.join("real-bin");
        fs::create_dir_all(&real_bin_dir).unwrap();
        let real_bin = real_bin_dir.join("litchat");
        fs::write(&real_bin, b"payload").unwrap();

        let real_target = tmp.0.join("real-target");
        fs::create_dir_all(real_target.join("existing-sub")).unwrap();

        // Symlinked output directory with trailing slash (`sym-out/`)
        let sym_out = tmp.0.join("sym-out");
        symlink(&real_target, &sym_out).unwrap();
        let sym_out_trailing = PathBuf::from(format!("{}/", sym_out.display()));
        let err = ensure_safe_output_dir(&sym_out_trailing).expect_err("sym-out/ with trailing slash must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        // Non-existent subdirectory under symlinked parent (`sym-parent/new-sub`)
        let sym_parent = tmp.0.join("sym-parent");
        symlink(&real_target, &sym_parent).unwrap();
        let err = ensure_safe_output_dir(&sym_parent.join("new-sub")).expect_err("sym-parent/new-sub must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        // Existing subdirectory under symlinked parent (`sym-parent/existing-sub`)
        let err =
            ensure_safe_output_dir(&sym_parent.join("existing-sub")).expect_err("sym-parent/existing-sub must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        // Source binary under symlinked parent (`sym-src-parent/litchat`)
        let sym_src_parent = tmp.0.join("sym-src-parent");
        symlink(&real_bin_dir, &sym_src_parent).unwrap();
        let err = ensure_regular_source(&sym_src_parent.join("litchat")).expect_err("sym-src-parent/litchat must fail");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        // Also confirm dist() rejects sym-out/ and sym-parent/new-sub before touching target
        let err = dist(&real_bin, &sym_out_trailing).expect_err("dist must reject sym-out/");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");
        let err = dist(&real_bin, &sym_parent.join("new-sub")).expect_err("dist must reject sym-parent/new-sub");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");
    }
}
