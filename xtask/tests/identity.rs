use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

const UPSTREAM_ALLOWLIST: &[&str] = &[
    "BarefootJoey/witchat",
    "permissionlesstech/bitchat",
    "permissionlesstech/bitchat-android",
    "youhanasheriff/bitchat-desktop",
    "rust-lang/crates.io-index",
];

const SKIP_SLUG_SCAN: &[&str] = &["UPSTREAM-CHANGELOG.md"];

const BINARY_EXTENSIONS: &[&str] = &[
    "png", "ico", "jpg", "jpeg", "gif", "webp", "bmp", "pdf", "zip", "gz", "tar", "xz", "woff", "woff2", "ttf", "otf",
    "exe", "dll", "so", "dylib", "wasm",
];

#[derive(Debug, PartialEq, Eq)]
struct Finding {
    file: String,
    line: usize,
    slug: String,
}

#[derive(Debug, PartialEq, Eq)]
enum TrackedFiles {
    Files(Vec<String>),
    NoGitDirectory,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GitHubHost {
    Web,
    Raw,
    Api,
}

fn forbidden_retired_slug() -> String {
    ["jeremiah-k", "litchat"].join("/")
}

fn gh_host() -> String {
    ["github", "com"].join(".")
}

fn raw_gh_host() -> String {
    ["raw", "githubusercontent", "com"].join(".")
}

fn api_gh_host() -> String {
    ["api", "github", "com"].join(".")
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask manifest directory has workspace root parent")
        .to_path_buf()
}

fn strip_hash_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) => {
                if q == b'"' && b == b'\\' {
                    i += 2;
                    continue;
                }
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'"' | b'\'' => quote = Some(b),
                b'#' => return &line[..i],
                _ => {}
            },
        }
        i += 1;
    }
    line
}

fn unquote_scalar(raw: &str) -> Option<&str> {
    let s = raw.trim();
    if s.len() >= 2 && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\''))) {
        Some(&s[1..s.len() - 1])
    } else if !s.is_empty() && !s.starts_with('"') && !s.starts_with('\'') {
        Some(s)
    } else {
        None
    }
}

fn is_owner_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'-'
}

fn is_repo_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
}

fn percent_decode_ascii(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_exact_github_repo_url(url: &str) -> Result<String, String> {
    let trimmed = url.trim().trim_end_matches('/');
    let lower = trimmed.to_ascii_lowercase();
    let gh = gh_host();
    let https_prefix = format!("https://{gh}/");
    let http_prefix = format!("http://{gh}/");
    let rest = if lower.starts_with(&https_prefix) {
        &trimmed[https_prefix.len()..]
    } else if lower.starts_with(&http_prefix) {
        &trimmed[http_prefix.len()..]
    } else {
        return Err(format!("repository URL is not a GitHub repository URL: {url}"));
    };

    let (owner, raw_repo) =
        rest.split_once('/').ok_or_else(|| format!("repository URL missing owner/name path: {url}"))?;
    if raw_repo.contains('/') {
        return Err(format!("repository URL has extra path segments: {url}"));
    }
    let repo = raw_repo.strip_suffix(".git").unwrap_or(raw_repo);
    if owner.is_empty() || repo.is_empty() || !owner.bytes().all(is_owner_byte) || !repo.bytes().all(is_repo_byte) {
        return Err(format!("repository URL has invalid owner/name slug: {url}"));
    }
    Ok(format!("{owner}/{repo}"))
}

fn read_workspace_repository_slug(cargo_toml: &str) -> Result<String, String> {
    let mut in_workspace_package = false;
    for raw_line in cargo_toml.lines() {
        let line = strip_hash_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            if line.starts_with("[[") && line.ends_with("]]") {
                in_workspace_package = false;
                continue;
            }
            let header: String = line[1..line.len() - 1].split('.').map(str::trim).collect::<Vec<_>>().join(".");
            in_workspace_package = header == "workspace.package";
            continue;
        }
        if !in_workspace_package {
            continue;
        }
        if let Some((key, val)) = line.split_once('=') {
            if key.trim() == "repository" {
                let raw = val.trim();
                let quoted =
                    (raw.starts_with('"') && raw.ends_with('"')) || (raw.starts_with('\'') && raw.ends_with('\''));
                if !quoted || raw.len() < 2 {
                    return Err(format!("[workspace.package] repository must be a quoted string: {raw}"));
                }
                return parse_exact_github_repo_url(&raw[1..raw.len() - 1]);
            }
        }
    }
    Err("missing repository under [workspace.package] in Cargo.toml".to_string())
}

fn is_url_delimiter(b: u8) -> bool {
    b.is_ascii_whitespace()
        || matches!(
            b,
            b'"' | b'\''
                | b'`'
                | b'<'
                | b'>'
                | b'('
                | b')'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b','
                | b';'
                | b'#'
                | b'?'
                | b'|'
                | b'\\'
        )
}

fn token_prefix_before(line: &str, pos: usize) -> &str {
    let bytes = line.as_bytes();
    let mut start = pos;
    while start > 0 && !is_url_delimiter(bytes[start - 1]) {
        start -= 1;
    }
    &line[start..pos]
}

fn next_host_match(lower: &str, offset: usize, hosts: &[(GitHubHost, String)]) -> Option<(usize, usize, GitHubHost)> {
    let mut best: Option<(usize, usize, GitHubHost)> = None;
    for (kind, needle) in hosts {
        if let Some(rel) = lower[offset..].find(needle.as_str()) {
            let pos = offset + rel;
            let len = needle.len();
            let replace = match best {
                None => true,
                Some((best_pos, best_len, _)) => pos < best_pos || (pos == best_pos && len > best_len),
            };
            if replace {
                best = Some((pos, len, *kind));
            }
        }
    }
    best
}

fn extract_github_slugs(line: &str) -> Vec<String> {
    let hosts = [(GitHubHost::Raw, raw_gh_host()), (GitHubHost::Api, api_gh_host()), (GitHubHost::Web, gh_host())];
    let lower = line.to_ascii_lowercase();
    let bytes = line.as_bytes();
    let mut slugs = Vec::new();
    let mut offset = 0;

    while let Some((pos, len, kind)) = next_host_match(&lower, offset, &hosts) {
        offset = pos + len;

        // Validate host left boundary.
        if pos > 0 {
            let prev = bytes[pos - 1];
            if prev.is_ascii_alphanumeric() || prev == b'-' || prev == b'_' {
                continue;
            }
            if prev == b'.' && !(kind == GitHubHost::Web && lower[..pos].ends_with("www.")) {
                continue;
            }
        }

        // Skip optional trailing DNS root dot (e.g. `github.com.`).
        let mut idx = pos + len;
        if bytes.get(idx) == Some(&b'.') {
            idx += 1;
        }

        // Parse optional `:port/` or `/` or SCP `:` separator.
        let prefix = token_prefix_before(line, pos);
        let has_scheme = prefix.contains("://");
        let is_scp_user = !has_scheme && prefix.ends_with('@');

        match bytes.get(idx) {
            Some(b'/') => {
                idx += 1;
            }
            Some(b':') => {
                let mut port_end = idx + 1;
                while port_end < bytes.len() && bytes[port_end].is_ascii_digit() {
                    port_end += 1;
                }
                let has_port_slash = port_end > idx + 1 && bytes.get(port_end) == Some(&b'/');
                if has_port_slash && !is_scp_user {
                    idx = port_end + 1;
                } else if kind == GitHubHost::Web {
                    idx += 1;
                } else {
                    continue;
                }
            }
            _ => continue,
        }

        // Read raw path slice up to the first URL delimiter.
        let path_start = idx;
        while idx < bytes.len() && !is_url_delimiter(bytes[idx]) {
            idx += 1;
        }
        let raw_path = &line[path_start..idx];

        // Normalize empty (`//`) and `.` (`/./`) path segments.
        let segments: Vec<&str> = raw_path.split('/').filter(|s| !s.is_empty() && *s != ".").collect();

        let (raw_owner, raw_repo) = match kind {
            GitHubHost::Api => {
                if !segments.first().is_some_and(|s| s.eq_ignore_ascii_case("repos")) {
                    continue;
                }
                match (segments.get(1), segments.get(2)) {
                    (Some(&o), Some(&r)) => (o, r),
                    _ => continue,
                }
            }
            GitHubHost::Web | GitHubHost::Raw => match (segments.first(), segments.get(1)) {
                (Some(&o), Some(&r)) => (o, r),
                _ => continue,
            },
        };

        let Some(owner) = percent_decode_ascii(raw_owner) else {
            continue;
        };
        let Some(decoded_repo) = percent_decode_ascii(raw_repo) else {
            continue;
        };
        let trimmed_repo = decoded_repo.trim_end_matches('.');
        let repo = trimmed_repo.strip_suffix(".git").unwrap_or(trimmed_repo);

        if owner.is_empty() || repo.is_empty() || !owner.bytes().all(is_owner_byte) || !repo.bytes().all(is_repo_byte) {
            continue;
        }
        slugs.push(format!("{owner}/{repo}"));
    }

    slugs
}

fn list_tracked_files(root: &Path) -> Result<TrackedFiles, String> {
    if !root.join(".git").exists() {
        return Ok(TrackedFiles::NoGitDirectory);
    }
    let output = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(root)
        .output()
        .map_err(|err| format!("failed to run git ls-files: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "git ls-files exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }

    let mut files = Vec::new();
    for entry in output.stdout.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let path =
            std::str::from_utf8(entry).map_err(|err| format!("non-UTF-8 tracked path from git ls-files: {err}"))?;
        files.push(path.to_string());
    }
    Ok(TrackedFiles::Files(files))
}

fn is_known_binary_asset(rel: &str, bytes: &[u8]) -> bool {
    if let Some(ext) = Path::new(rel).extension().and_then(|e| e.to_str()) {
        if BINARY_EXTENSIONS.iter().any(|b| b.eq_ignore_ascii_case(ext)) {
            return true;
        }
    }
    bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        || bytes.starts_with(b"\x00\x00\x01\x00")
        || bytes.starts_with(b"\xff\xd8\xff")
        || bytes.starts_with(b"GIF87a")
        || bytes.starts_with(b"GIF89a")
        || bytes.starts_with(b"%PDF-")
        || bytes.starts_with(b"PK\x03\x04")
        || bytes.starts_with(b"\x1f\x8b")
        || bytes.starts_with(b"\x7fELF")
}

fn scan_files_for_disallowed_slugs(
    root: &Path,
    files: &[String],
    allowed_constant: &str,
) -> Result<Vec<Finding>, String> {
    let mut findings = Vec::new();
    for rel in files {
        if SKIP_SLUG_SCAN.contains(&rel.as_str()) {
            continue;
        }
        let bytes = fs::read(root.join(rel)).map_err(|err| format!("read {rel}: {err}"))?;
        if is_known_binary_asset(rel, &bytes) {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        for (idx, line) in text.lines().enumerate() {
            for slug in extract_github_slugs(line) {
                if slug != allowed_constant && !UPSTREAM_ALLOWLIST.contains(&slug.as_str()) {
                    findings.push(Finding { file: rel.clone(), line: idx + 1, slug });
                }
            }
        }
    }
    Ok(findings)
}

fn scan_files_for_forbidden_literal(root: &Path, files: &[String], forbidden: &str) -> Result<Vec<Finding>, String> {
    let needle = forbidden.to_ascii_lowercase();
    let mut findings = Vec::new();
    for rel in files {
        let bytes = fs::read(root.join(rel)).map_err(|err| format!("read {rel}: {err}"))?;
        if is_known_binary_asset(rel, &bytes) {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        for (idx, line) in text.lines().enumerate() {
            if line.to_ascii_lowercase().contains(&needle) {
                findings.push(Finding { file: rel.clone(), line: idx + 1, slug: forbidden.to_string() });
            }
        }
    }
    Ok(findings)
}

fn check_pinned_repository_links(root: &Path, expected_slug: &str) -> Result<(), String> {
    let gh = gh_host();
    let expected_releases = format!("https://{gh}/{expected_slug}/releases");
    let expected_advisories = format!("https://{gh}/{expected_slug}/security/advisories/new");

    let checks = [
        ("README.md", &expected_releases),
        ("SECURITY.md", &expected_advisories),
        (".github/ISSUE_TEMPLATE/config.yml", &expected_advisories),
    ];

    for (rel, expected_url) in checks {
        let content = fs::read_to_string(root.join(rel)).map_err(|err| format!("read {rel}: {err}"))?;
        if !content.contains(expected_url.as_str()) {
            return Err(format!("{rel} must link to workspace repository URL {expected_url}"));
        }
    }
    Ok(())
}

fn handle_missing_git(root: &Path, ci_env: Option<&OsStr>) -> Result<(), String> {
    if ci_env.is_some() {
        return Err(format!(
            "refusing to skip tracked-file identity scan under CI: .git is not present at {}",
            root.display()
        ));
    }
    eprintln!("skipping tracked-file identity scan: .git is not present at {}", root.display());
    Ok(())
}

fn check_release_tag_prefix(release_yml: &str) -> Result<String, String> {
    let mut top_section = String::new();
    let mut push_indent: Option<usize> = None;
    let mut tags_indent: Option<usize> = None;
    let mut tag_triggers: Vec<String> = Vec::new();
    let mut tag_prefix: Option<String> = None;

    for raw_line in release_yml.lines() {
        let cleaned = strip_hash_comment(raw_line).trim_end();
        let trimmed = cleaned.trim_start();
        if trimmed.is_empty() {
            continue;
        }
        let indent = cleaned.len() - trimmed.len();

        if indent == 0 {
            push_indent = None;
            tags_indent = None;
            if let Some((key, _)) = trimmed.split_once(':') {
                top_section = key.trim().to_string();
            } else {
                top_section.clear();
            }
            continue;
        }

        if top_section == "on" {
            if let Some(t_indent) = tags_indent {
                if indent < t_indent || (indent == t_indent && !trimmed.starts_with('-')) {
                    tags_indent = None;
                } else if let Some(item) = trimmed.strip_prefix('-') {
                    if let Some(val) = unquote_scalar(item) {
                        tag_triggers.push(val.to_string());
                    }
                    continue;
                }
            }

            if let Some(p_indent) = push_indent {
                if indent <= p_indent {
                    push_indent = None;
                } else if let Some((key, rest)) = trimmed.split_once(':') {
                    if key.trim() == "tags" {
                        let rest = rest.trim();
                        if rest.is_empty() {
                            tags_indent = Some(indent);
                        } else if rest.starts_with('[') && rest.ends_with(']') {
                            for item in rest[1..rest.len() - 1].split(',') {
                                if let Some(val) = unquote_scalar(item) {
                                    tag_triggers.push(val.to_string());
                                }
                            }
                        } else {
                            return Err(format!("unsupported on.push.tags syntax: {rest}"));
                        }
                    }
                }
            }

            if push_indent.is_none() {
                if let Some((key, _)) = trimmed.split_once(':') {
                    if key.trim() == "push" {
                        push_indent = Some(indent);
                    }
                }
            }
        } else if top_section == "env" {
            if let Some((key, rest)) = trimmed.split_once(':') {
                if key.trim() == "TAG_PREFIX" {
                    let val = unquote_scalar(rest).ok_or_else(|| format!("invalid env.TAG_PREFIX value: {rest}"))?;
                    tag_prefix = Some(val.to_string());
                }
            }
        }
    }

    let prefix = tag_prefix.ok_or_else(|| "missing env.TAG_PREFIX in release.yml".to_string())?;
    if prefix.is_empty() {
        return Err("env.TAG_PREFIX in release.yml is empty".to_string());
    }
    if tag_triggers.len() != 1 {
        return Err(format!("expected exactly one on.push.tags trigger in release.yml, found {:?}", tag_triggers));
    }
    let trigger = &tag_triggers[0];
    let trigger_prefix = trigger
        .strip_suffix('*')
        .ok_or_else(|| format!("release.yml tag trigger '{trigger}' must end with '*' wildcard"))?;
    if trigger_prefix != prefix {
        return Err(format!("release.yml tag trigger '{trigger}' does not match env.TAG_PREFIX '{prefix}'"));
    }
    Ok(prefix)
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("litchat-identity-test-{}-{}-{n}", std::process::id(), label));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, rel: &str, bytes: &[u8]) {
        let full = self.0.join(rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(full, bytes).unwrap();
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn gh_url(owner: &str, repo: &str, suffix: &str) -> String {
    format!("https://{}/{owner}/{repo}{suffix}", gh_host())
}

fn init_fixture_git_repo(dir: &Path) {
    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .expect("git binary must be available for fixture tests");
        assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
    };
    run_git(&["init", "-q"]);
    run_git(&["add", "-A"]);
}

#[test]
fn parses_workspace_package_repository_slug_only() {
    let toml = format!(
        "[package]\nrepository = \"{}\"\n\n[workspace.package]\nversion = \"0.2.0\"\nrepository = \"{}\"\n\n[workspace.dependencies]\nrepository = \"{}\"\n",
        gh_url("wrong", "before", ""),
        gh_url("owner-one", "repo-one", ""),
        gh_url("wrong", "after", ""),
    );
    assert_eq!(read_workspace_repository_slug(&toml).unwrap(), "owner-one/repo-one");

    let trailing_git = format!("[workspace.package]\nrepository = \"{}\"\n", gh_url("owner-two", "repo.two", ".git"));
    assert_eq!(read_workspace_repository_slug(&trailing_git).unwrap(), "owner-two/repo.two");

    let missing = "[workspace.package]\nversion = \"0.2.0\"\n";
    assert!(read_workspace_repository_slug(missing).is_err());
}

#[test]
fn extracts_github_slugs_and_ignores_templates_and_other_hosts() {
    let host = gh_host();
    let line = format!(
        "See ({}) and [b]({}) and registry+{} plus https://{host}/{{repo}}/blob/{{ref}}/x and https://not{host}/bad/host and https://{host}/$GITHUB_REPOSITORY/blob/main",
        gh_url("BarefootJoey", "witchat", ""),
        gh_url("owner-a", "repo-b", "/releases/tag/v1"),
        gh_url("rust-lang", "crates.io-index", ""),
    );
    assert_eq!(
        extract_github_slugs(&line),
        vec!["BarefootJoey/witchat".to_string(), "owner-a/repo-b".to_string(), "rust-lang/crates.io-index".to_string(),]
    );

    let sentence = format!("Visit {}.", gh_url("alpha", "beta", ""));
    assert_eq!(extract_github_slugs(&sentence), vec!["alpha/beta"]);

    let dot_git = format!("clone {}", gh_url("alpha", "gamma", ".git"));
    assert_eq!(extract_github_slugs(&dot_git), vec!["alpha/gamma"]);
}

#[test]
fn extracts_extended_github_url_forms_and_normalizes_paths() {
    let gh = gh_host();
    let raw = raw_gh_host();
    let api = api_gh_host();

    assert_eq!(extract_github_slugs(&format!("git@{gh}:ssh-owner/ssh-repo.git")), vec!["ssh-owner/ssh-repo"]);
    assert_eq!(
        extract_github_slugs(&format!("ssh://git@{gh}:22/ssh-owner/port-repo.git")),
        vec!["ssh-owner/port-repo"]
    );
    assert_eq!(extract_github_slugs(&format!("https://{gh}:443/port-owner/port-repo")), vec!["port-owner/port-repo"]);
    assert_eq!(extract_github_slugs(&format!("https://{gh}./dot-owner/dot-repo")), vec!["dot-owner/dot-repo"]);
    assert_eq!(extract_github_slugs(&format!("git@{gh}.:dot-ssh/dot-repo.git")), vec!["dot-ssh/dot-repo"]);
    assert_eq!(extract_github_slugs(&format!("https://{gh}/./norm-a/norm-b")), vec!["norm-a/norm-b"]);
    assert_eq!(extract_github_slugs(&format!("https://{gh}//norm-c//norm-d")), vec!["norm-c/norm-d"]);
    assert_eq!(extract_github_slugs(&format!("https://{gh}/pct-owner/%72epo")), vec!["pct-owner/repo"]);
    assert_eq!(
        extract_github_slugs(&format!("https://{raw}/raw-owner/raw-repo/main/README.md")),
        vec!["raw-owner/raw-repo"]
    );
    assert_eq!(extract_github_slugs(&format!("https://{api}/repos/api-owner/api-repo")), vec!["api-owner/api-repo"]);
    assert_eq!(
        extract_github_slugs(&format!("https://{api}/repos/jeremiah-k/witchat/releases")),
        vec!["jeremiah-k/witchat"]
    );
}

#[test]
fn fixture_scan_checks_cargo_lock_and_lossy_non_utf8_and_nul_text_files() {
    let tmp = TempDir::new("lock-and-lossy");
    let lock_ok_and_bad = format!(
        "source = \"registry+{}\"\nsource = \"git+{}#deadbeef\"\n",
        gh_url("rust-lang", "crates.io-index", ""),
        gh_url("rogue-lock", "bad-crate", ""),
    );
    tmp.write("Cargo.lock", lock_ok_and_bad.as_bytes());

    let mut latin1_rc = b"// \xa9 2026\nVALUE \"URL\", \"".to_vec();
    latin1_rc.extend_from_slice(gh_url("latin1-owner", "latin1-repo", "").as_bytes());
    latin1_rc.extend_from_slice(b"\"\n");
    tmp.write("crates/app/app.rc", &latin1_rc);

    let mut nul_txt = b"\x00".to_vec();
    nul_txt.extend_from_slice(gh_url("nul-owner", "nul-repo", "").as_bytes());
    nul_txt.push(b'\n');
    tmp.write("docs/nul.txt", &nul_txt);

    let files = vec!["Cargo.lock".to_string(), "crates/app/app.rc".to_string(), "docs/nul.txt".to_string()];
    let findings = scan_files_for_disallowed_slugs(&tmp.0, &files, "example-owner/canonical-repo").unwrap();
    assert_eq!(
        findings,
        vec![
            Finding { file: "Cargo.lock".to_string(), line: 2, slug: "rogue-lock/bad-crate".to_string() },
            Finding { file: "crates/app/app.rc".to_string(), line: 2, slug: "latin1-owner/latin1-repo".to_string() },
            Finding { file: "docs/nul.txt".to_string(), line: 1, slug: "nul-owner/nul-repo".to_string() },
        ]
    );
}

#[test]
fn fixture_pins_fork_owned_release_and_security_links_and_ci_missing_git() {
    let tmp = TempDir::new("pinned-and-ci");
    tmp.write(
        "README.md",
        format!("[LitChat releases]({})\n", gh_url("example-owner", "canonical-repo", "/releases")).as_bytes(),
    );
    tmp.write(
        "SECURITY.md",
        format!("[Report]({})\n", gh_url("example-owner", "canonical-repo", "/security/advisories/new")).as_bytes(),
    );
    tmp.write(
        ".github/ISSUE_TEMPLATE/config.yml",
        format!("url: {}\n", gh_url("example-owner", "canonical-repo", "/security/advisories/new")).as_bytes(),
    );
    check_pinned_repository_links(&tmp.0, "example-owner/canonical-repo").unwrap();

    // Substituting an allowlisted upstream slug in README releases must fail
    tmp.write(
        "README.md",
        format!("[LitChat releases]({})\n", gh_url("BarefootJoey", "witchat", "/releases")).as_bytes(),
    );
    assert!(check_pinned_repository_links(&tmp.0, "example-owner/canonical-repo").is_err());

    // Missing .git fails when CI env var is set, skips cleanly when unset
    assert!(handle_missing_git(&tmp.0, Some(OsStr::new("true"))).is_err());
    assert!(handle_missing_git(&tmp.0, None).is_ok());
}

#[test]
fn fixture_scan_reports_disallowed_slug_and_skips_excluded_and_binary_files() {
    let tmp = TempDir::new("scan-fixtures");
    let ok_line = format!(
        "home: {}\nupstream: {}\n",
        gh_url("example-owner", "canonical-repo", "/releases"),
        gh_url("permissionlesstech", "bitchat", ""),
    );
    tmp.write("README.md", ok_line.as_bytes());
    let bad_doc = format!("first line\nsecond line: {}\n", gh_url("rogue-owner", "rogue-repo", "/issues"));
    tmp.write("docs/bad.md", bad_doc.as_bytes());
    let valid_lock = format!("source = \"registry+{}\"\n", gh_url("rust-lang", "crates.io-index", ""));
    tmp.write("Cargo.lock", valid_lock.as_bytes());
    let skipped_upstream = format!("historical: {}\n", gh_url("ignored", "upstream-entry", ""));
    tmp.write("UPSTREAM-CHANGELOG.md", skipped_upstream.as_bytes());
    let mut binary = b"\x89PNG\r\n\x1a\n\x00\x00".to_vec();
    binary.extend_from_slice(gh_url("ignored", "binary-entry", "").as_bytes());
    tmp.write("assets/icon.png", &binary);

    init_fixture_git_repo(&tmp.0);
    let tracked = match list_tracked_files(&tmp.0).unwrap() {
        TrackedFiles::Files(files) => files,
        TrackedFiles::NoGitDirectory => panic!("initialized git fixture must report tracked files"),
    };
    let set: BTreeSet<&str> = tracked.iter().map(String::as_str).collect();
    assert!(set.contains("README.md"));
    assert!(set.contains("docs/bad.md"));
    assert!(set.contains("Cargo.lock"));
    assert!(set.contains("UPSTREAM-CHANGELOG.md"));
    assert!(set.contains("assets/icon.png"));

    let findings = scan_files_for_disallowed_slugs(&tmp.0, &tracked, "example-owner/canonical-repo").unwrap();
    assert_eq!(
        findings,
        vec![Finding { file: "docs/bad.md".to_string(), line: 2, slug: "rogue-owner/rogue-repo".to_string() }]
    );
}

#[test]
fn fixture_scan_detects_retired_slug_and_handles_missing_git_dir() {
    let tmp = TempDir::new("retired-and-nogit");
    let retired = forbidden_retired_slug();
    let content = format!("line 1\nsee {} for details\n", retired.to_uppercase());
    tmp.write("notes.md", content.as_bytes());

    assert_eq!(list_tracked_files(&tmp.0).unwrap(), TrackedFiles::NoGitDirectory);

    let findings = scan_files_for_forbidden_literal(&tmp.0, &["notes.md".to_string()], &retired).unwrap();
    assert_eq!(findings, vec![Finding { file: "notes.md".to_string(), line: 2, slug: retired }]);
}

#[test]
fn checks_release_workflow_tag_trigger_against_tag_prefix() {
    let inline_ok = "on:\n  push:\n    tags: ['litchat-v*']\n  workflow_dispatch:\n\nenv:\n  TAG_PREFIX: litchat-v\n";
    assert_eq!(check_release_tag_prefix(inline_ok).unwrap(), "litchat-v");

    let block_ok = "on:\n  push:\n    tags:\n      - \"litchat-v*\"\nenv:\n  TAG_PREFIX: 'litchat-v'\n";
    assert_eq!(check_release_tag_prefix(block_ok).unwrap(), "litchat-v");

    let mismatch = "on:\n  push:\n    tags: ['v*']\nenv:\n  TAG_PREFIX: litchat-v\n";
    assert!(check_release_tag_prefix(mismatch).is_err());

    let missing_env = "on:\n  push:\n    tags: ['litchat-v*']\njobs:\n  build:\n";
    assert!(check_release_tag_prefix(missing_env).is_err());

    let no_wildcard = "on:\n  push:\n    tags: ['litchat-v']\nenv:\n  TAG_PREFIX: litchat-v\n";
    assert!(check_release_tag_prefix(no_wildcard).is_err());
}

#[test]
fn repository_tracked_files_stay_on_workspace_constant() {
    let root = workspace_root();
    let cargo_toml = fs::read_to_string(root.join("Cargo.toml")).expect("read root Cargo.toml");
    let repo_slug = read_workspace_repository_slug(&cargo_toml).expect("parse [workspace.package] repository");

    check_pinned_repository_links(&root, &repo_slug).expect("fork-owned release and security links must stay pinned");

    let tracked = match list_tracked_files(&root).expect("list tracked files via git ls-files") {
        TrackedFiles::Files(files) => files,
        TrackedFiles::NoGitDirectory => {
            handle_missing_git(&root, std::env::var_os("CI").as_deref())
                .expect("CI requires .git for tracked-file identity scan");
            return;
        }
    };

    let disallowed = scan_files_for_disallowed_slugs(&root, &tracked, &repo_slug)
        .expect("scan tracked files for disallowed GitHub slugs");
    assert!(
        disallowed.is_empty(),
        "found disallowed GitHub repository slugs (expected {repo_slug} or upstream allowlist {:?}):\n{}",
        UPSTREAM_ALLOWLIST,
        disallowed.iter().map(|f| format!("  {}:{}: {}", f.file, f.line, f.slug)).collect::<Vec<_>>().join("\n")
    );

    let retired = forbidden_retired_slug();
    let retired_hits = scan_files_for_forbidden_literal(&root, &tracked, &retired)
        .expect("scan tracked files for retired repository slug");
    assert!(
        retired_hits.is_empty(),
        "found retired repository slug in tracked files:\n{}",
        retired_hits.iter().map(|f| format!("  {}:{}: {}", f.file, f.line, f.slug)).collect::<Vec<_>>().join("\n")
    );
}

#[test]
fn release_workflow_tag_trigger_matches_tag_prefix() {
    let root = workspace_root();
    let release_yml =
        fs::read_to_string(root.join(".github/workflows/release.yml")).expect("read .github/workflows/release.yml");
    let prefix = check_release_tag_prefix(&release_yml).expect("release.yml tag trigger must equal env.TAG_PREFIX");
    assert!(!prefix.is_empty());
}
