//! Dependency notices from `cargo metadata`: every crate linked into the
//! app for this target (normal dependencies only; build scripts,
//! dev-dependencies, and proc-macros are not shipped), with relied-on license,
//! repository, copyright notices, verbatim NOTICE files, and deduplicated
//! full license texts.

use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

/// Licenses a shipped crate may use: MIT/BSD/Apache plus other permissive,
/// no-copyleft terms. `Unicode-3.0` covers ICU data tables;
/// `CDLA-Permissive-2.0` covers the Mozilla root list in `webpki-roots`.
const ALLOWED: &[&str] = &[
    "MIT",
    "MIT-0",
    "Apache-2.0",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "ISC",
    "0BSD",
    "Zlib",
    "Unlicense",
    "CC0-1.0",
    "BSL-1.0",
    "Unicode-3.0",
    "Unicode-DFS-2016",
    "CDLA-Permissive-2.0",
];

/// Explicit allowlist of SPDX `(base_license, exception)` pairs.
const ALLOWED_EXCEPTIONS: &[(&str, &str)] = &[("Apache-2.0", "LLVM-exception")];

/// Maximum nested directory depth when walking `licenses/` or `licences/`
/// inside a crate package.
const MAX_NESTED_LICENSE_DEPTH: usize = 8;

/// Explicit exceptions for crates whose license text cannot be sourced from
/// either the crate package or the vendored canonical texts.
///
/// Format: `(crate_name, spdx_id, justification)`.
/// Kept empty because vendored canonical texts cover every allowlisted license;
/// adding an entry requires a written justification here and in the release audit.
const MISSING_TEXT_EXCEPTIONS: &[(&str, &str, &str)] = &[];

const LICENSE_FILE_PREFIXES: &[&str] = &["license", "licence", "copying", "unlicense"];
const NOTICE_FILE_PREFIXES: &[&str] = &["notice"];
const COPYRIGHT_FILE_PREFIXES: &[&str] = &["copyright"];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LicenseTerm {
    pub id: String,
    pub exception: Option<String>,
}

impl LicenseTerm {
    pub fn display(&self) -> String {
        match &self.exception {
            Some(exc) => format!("{} WITH {exc}", self.id),
            None => self.id.clone(),
        }
    }
}

pub fn package_version(metadata: &Value, name: &str) -> Result<String> {
    packages(metadata)?
        .iter()
        .find(|p| p["name"] == name)
        .and_then(|p| p["version"].as_str())
        .map(str::to_string)
        .with_context(|| format!("{name} not in cargo metadata"))
}

pub fn render(metadata: &Value, root: &str) -> Result<String> {
    render_with_fallback(metadata, root, vendored_text)
}

fn render_with_fallback<F>(metadata: &Value, root: &str, fallback_lookup: F) -> Result<String>
where
    F: Fn(&str) -> Option<&'static str>,
{
    let shipped = shipped_ids(metadata, root)?;
    let members: BTreeSet<&str> = metadata["workspace_members"]
        .as_array()
        .context("no workspace_members")?
        .iter()
        .filter_map(Value::as_str)
        .collect();

    let mut crates: BTreeMap<(String, String), &Value> = BTreeMap::new();
    for package in packages(metadata)? {
        let id = package["id"].as_str().unwrap_or_default();
        if !shipped.contains(id) || members.contains(id) {
            continue;
        }
        let name = package["name"].as_str().context("package missing name")?.to_string();
        let version = package["version"].as_str().context("package missing version")?.to_string();
        crates.insert((name, version), package);
    }

    let mut resolved_crates: Vec<ResolvedCrate> = Vec::with_capacity(crates.len());
    let mut distinct_texts: BTreeMap<TextKey, DistinctText> = BTreeMap::new();
    let mut verbatim_notices: Vec<VerbatimNotice> = Vec::new();

    for ((name, version), package) in &crates {
        let declared = package["license"].as_str().unwrap_or("").trim().to_string();
        let Some(relied) = relied_licenses(&declared) else {
            bail!(
                "cannot determine allowed relied-on license for shipped crate {name} {version} \
                 (declared: {:?}, license_file: {:?})",
                package["license"].as_str().unwrap_or(""),
                package["license_file"].as_str().unwrap_or("")
            );
        };

        let repository = package["repository"].as_str().unwrap_or("").trim().to_string();
        let pkg_dir = package["manifest_path"].as_str().filter(|s| !s.is_empty()).map(Path::new).and_then(Path::parent);

        let discovered = match pkg_dir {
            Some(dir) if dir.is_dir() => discover_package_files(dir)?,
            _ => DiscoveredFiles::default(),
        };

        let mut text_refs: Vec<CrateTextRef> = Vec::new();
        let mut copyright_sources: Vec<(String, String)> = Vec::new();
        let mut copyright_seen_paths: BTreeSet<String> = BTreeSet::new();

        for term in &relied {
            let resolved_term = resolve_term_text(name, version, term, &discovered.license_files, &fallback_lookup)?;

            match resolved_term {
                ResolvedTerm::Text { key, display_text, origin, matched_file } => {
                    if let Some((rel, raw)) = matched_file {
                        if copyright_seen_paths.insert(rel.clone()) {
                            copyright_sources.push((rel, raw));
                        }
                    } else {
                        // Even on fallback (e.g., crate shipped an appendix-stripped Apache-2.0 file),
                        // preserve concrete copyright lines from any crate file matching this license.
                        for (rel, raw) in &discovered.license_files {
                            if (file_hints_license(rel, &term.id) || is_generic_license_filename(rel))
                                && copyright_seen_paths.insert(rel.clone())
                            {
                                copyright_sources.push((rel.clone(), raw.clone()));
                            }
                        }
                    }

                    let entry = distinct_texts.entry(key.clone()).or_insert_with(|| DistinctText {
                        spdx_label: key.spdx_label.clone(),
                        body: display_text.clone(),
                        from_crate_count: 0,
                        from_fallback_count: 0,
                    });
                    match &origin {
                        TextOrigin::CratePackage(_) => {
                            if entry.from_crate_count == 0 {
                                entry.body = display_text;
                            }
                            entry.from_crate_count += 1;
                        }
                        TextOrigin::VendoredFallback => entry.from_fallback_count += 1,
                    }
                    text_refs.push(CrateTextRef::Text { key, origin });
                }
                ResolvedTerm::Exempted(reason) => {
                    text_refs.push(CrateTextRef::Exempted(reason));
                }
            }
        }

        for (rel, raw) in &discovered.copyright_files {
            if copyright_seen_paths.insert(rel.clone()) {
                copyright_sources.push((rel.clone(), raw.clone()));
            }
        }

        let mut notice_paths: Vec<String> = Vec::new();
        for (rel, raw) in &discovered.notice_files {
            if copyright_seen_paths.insert(rel.clone()) {
                copyright_sources.push((rel.clone(), raw.clone()));
            }
            notice_paths.push(rel.clone());
            verbatim_notices.push(VerbatimNotice {
                crate_name: name.clone(),
                crate_version: version.clone(),
                rel_path: rel.clone(),
                content: raw.clone(),
            });
        }

        let copyrights = extract_copyright_lines(&copyright_sources);
        let relied_display = relied.iter().map(LicenseTerm::display).collect::<Vec<_>>().join(" AND ");

        resolved_crates.push(ResolvedCrate {
            name: name.clone(),
            version: version.clone(),
            declared,
            relied_display,
            repository,
            copyrights,
            text_refs,
            notice_paths,
        });
    }

    // Assign deterministic human-readable IDs to each distinct license text.
    // Order: grouped by SPDX label alphabetically, canonical body first within each label.
    let mut per_label_counter: BTreeMap<String, usize> = BTreeMap::new();
    let mut key_to_id: BTreeMap<TextKey, String> = BTreeMap::new();
    let mut ordered_texts: Vec<(String, &DistinctText)> = Vec::with_capacity(distinct_texts.len());
    for (key, text) in &distinct_texts {
        let count = per_label_counter.entry(key.spdx_label.clone()).or_insert(0);
        *count += 1;
        let id = format!("{}-{count}", key.spdx_label);
        key_to_id.insert(key.clone(), id.clone());
        ordered_texts.push((id, text));
    }

    let mut out = String::new();
    out.push_str(
        "LitChat third-party notices\n\
         ===========================\n\
         \n\
         Generated from Cargo.lock by `cargo run -p litchat-xtask -- dist`.\n\
         Lists every third-party crate linked into this binary, the license this build\n\
         relies on, its repository, copyright notices extracted from the crate package,\n\
         verbatim NOTICE files, and the full text of every distinct relied-on license.\n\
         Where a crate packages no usable text for an allowlisted license, the canonical\n\
         full text vendored in litchat-xtask is included and marked as a fallback.\n\
         \n\
         1. Crate Index\n\
         --------------\n\n",
    );

    for item in &resolved_crates {
        out.push_str(&format!("{} {}\n", item.name, item.version));
        out.push_str(&format!("  relied on:   {} (declared: {})\n", item.relied_display, item.declared));
        if item.repository.is_empty() {
            out.push_str("  repository:  (none declared)\n");
        } else {
            out.push_str(&format!("  repository:  {}\n", item.repository));
        }
        if item.copyrights.is_empty() {
            out.push_str("  copyright:   (no copyright notice shipped in crate package)\n");
        } else {
            for (idx, line) in item.copyrights.iter().enumerate() {
                if idx == 0 {
                    out.push_str(&format!("  copyright:   {line}\n"));
                } else {
                    out.push_str(&format!("               {line}\n"));
                }
            }
        }
        for tref in &item.text_refs {
            match tref {
                CrateTextRef::Text { key, origin: TextOrigin::CratePackage(rel) } => {
                    let id = &key_to_id[key];
                    out.push_str(&format!("  text ref:    [{id}] (sourced from crate package: {rel})\n"));
                }
                CrateTextRef::Text { key, origin: TextOrigin::VendoredFallback } => {
                    let id = &key_to_id[key];
                    out.push_str(&format!(
                        "  text ref:    [{id}] (vendored canonical fallback; crate packaged no usable text)\n"
                    ));
                }
                CrateTextRef::Exempted(reason) => {
                    out.push_str(&format!("  text ref:    (exempted: {reason})\n"));
                }
            }
        }
        for npath in &item.notice_paths {
            out.push_str(&format!("  notice file: {npath} (included verbatim below)\n"));
        }
        out.push('\n');
    }

    out.push_str(&format!(
        "Summary: {} crates, {} distinct license texts, {} verbatim NOTICE files.\n\n",
        resolved_crates.len(),
        ordered_texts.len(),
        verbatim_notices.len()
    ));

    out.push_str("2. Verbatim NOTICE Files\n------------------------\n\n");
    if verbatim_notices.is_empty() {
        out.push_str("(No shipped third-party crate packaged a NOTICE file.)\n\n");
    } else {
        for notice in &verbatim_notices {
            out.push_str(&format!("=== {} {} : {} ===\n", notice.crate_name, notice.crate_version, notice.rel_path));
            out.push_str(notice.content.trim_end_matches('\n'));
            out.push_str("\n\n");
        }
    }

    out.push_str("3. License Texts\n----------------\n\n");
    for (id, text) in &ordered_texts {
        let provenance = match (text.from_crate_count, text.from_fallback_count) {
            (c, 0) => format!("sourced from crate packages ({c} crate(s))"),
            (0, f) => format!("vendored canonical text in litchat-xtask (fallback for {f} crate(s))"),
            (c, f) => format!(
                "sourced from crate packages ({c} crate(s)); also used as vendored canonical fallback ({f} crate(s))"
            ),
        };
        out.push_str(&format!("=== [{id}] {} ({provenance}) ===\n\n", text.spdx_label));
        out.push_str(text.body.trim_end());
        out.push_str("\n\n");
    }

    out.push_str(&format!("{} crates\n", resolved_crates.len()));
    Ok(out)
}

#[derive(Default)]
struct DiscoveredFiles {
    license_files: Vec<(String, String)>,
    notice_files: Vec<(String, String)>,
    copyright_files: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TextKey {
    spdx_label: String,
    is_non_canonical: bool,
    normalized_body: String,
}

struct DistinctText {
    spdx_label: String,
    body: String,
    from_crate_count: usize,
    from_fallback_count: usize,
}

enum TextOrigin {
    CratePackage(String),
    VendoredFallback,
}

enum CrateTextRef {
    Text { key: TextKey, origin: TextOrigin },
    Exempted(String),
}

struct ResolvedCrate {
    name: String,
    version: String,
    declared: String,
    relied_display: String,
    repository: String,
    copyrights: Vec<String>,
    text_refs: Vec<CrateTextRef>,
    notice_paths: Vec<String>,
}

struct VerbatimNotice {
    crate_name: String,
    crate_version: String,
    rel_path: String,
    content: String,
}

enum ResolvedTerm {
    Text { key: TextKey, display_text: String, origin: TextOrigin, matched_file: Option<(String, String)> },
    Exempted(String),
}

fn discover_package_files(pkg_dir: &Path) -> Result<DiscoveredFiles> {
    let mut candidate_paths: Vec<(String, PathBuf)> = Vec::new();

    for entry in fs::read_dir(pkg_dir).with_context(|| format!("read crate directory {}", pkg_dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let file_name = entry.file_name();
        let Some(name_str) = file_name.to_str() else {
            continue;
        };
        let lower = name_str.to_ascii_lowercase();
        let is_candidate_file = has_any_prefix(&lower, LICENSE_FILE_PREFIXES)
            || has_any_prefix(&lower, NOTICE_FILE_PREFIXES)
            || has_any_prefix(&lower, COPYRIGHT_FILE_PREFIXES);
        let is_license_dir = lower == "licenses" || lower == "licences";
        if !is_candidate_file && !is_license_dir {
            continue;
        }
        let meta = fs::symlink_metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if meta.file_type().is_symlink() {
            bail!("refusing symlink in crate package: {}", path.display());
        }
        if is_candidate_file && meta.file_type().is_file() {
            candidate_paths.push((name_str.to_string(), path));
        } else if is_license_dir && meta.file_type().is_dir() {
            collect_nested_files(&path, name_str, 1, &mut candidate_paths)?;
        }
    }

    candidate_paths.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = DiscoveredFiles::default();
    for (rel, path) in candidate_paths {
        let base_lower = Path::new(&rel).file_name().and_then(|n| n.to_str()).unwrap_or("").to_ascii_lowercase();
        if base_lower.ends_with(".spdx") {
            continue;
        }
        let bytes = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let text = std::str::from_utf8(&bytes)
            .with_context(|| format!("non-UTF-8 license or notice file: {}", path.display()))?;
        let raw = text.replace("\r\n", "\n").replace('\r', "\n");
        if has_any_prefix(&base_lower, NOTICE_FILE_PREFIXES) {
            out.notice_files.push((rel, raw));
        } else if has_any_prefix(&base_lower, COPYRIGHT_FILE_PREFIXES) {
            out.copyright_files.push((rel, raw));
        } else {
            out.license_files.push((rel, raw));
        }
    }

    Ok(out)
}

fn collect_nested_files(dir: &Path, rel_prefix: &str, depth: usize, out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    if depth > MAX_NESTED_LICENSE_DEPTH {
        bail!("nested license directory exceeds max depth ({MAX_NESTED_LICENSE_DEPTH}): {}", dir.display());
    }
    let mut entries: Vec<_> = fs::read_dir(dir)
        .with_context(|| format!("read nested license dir {}", dir.display()))?
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let rel = format!("{rel_prefix}/{name}");
        let meta = fs::symlink_metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if meta.file_type().is_symlink() {
            bail!("refusing symlink in crate package: {}", path.display());
        }
        if meta.file_type().is_file() {
            out.push((rel, path));
        } else if meta.file_type().is_dir() {
            collect_nested_files(&path, &rel, depth + 1, out)?;
        }
    }
    Ok(())
}

fn has_any_prefix(lower_name: &str, prefixes: &[&str]) -> bool {
    prefixes.iter().any(|p| lower_name.starts_with(p))
}

fn resolve_term_text<F>(
    crate_name: &str,
    crate_version: &str,
    term: &LicenseTerm,
    license_files: &[(String, String)],
    fallback_lookup: &F,
) -> Result<ResolvedTerm>
where
    F: Fn(&str) -> Option<&'static str>,
{
    let spdx_label = term.display();

    // Pass 1: filename hints for this license (excluding bundled third-party notice files).
    let hinted = license_files.iter().find(|(rel, raw)| {
        !is_third_party_bundle_file(rel) && file_hints_license(rel, &term.id) && matches_complete_term(term, raw)
    });

    // Pass 2: any non-third-party license file matching the complete text.
    let matched = hinted.or_else(|| {
        license_files.iter().find(|(rel, raw)| !is_third_party_bundle_file(rel) && matches_complete_term(term, raw))
    });

    if let Some((rel, raw)) = matched {
        let canonical = fallback_text_for_term(term, fallback_lookup);
        let stripped = strip_leading_header_lines(raw, &term.id);
        let stripped_norm = normalize_for_dedup(&stripped);
        let (is_non_canonical, display_text, normalized_body) = match canonical {
            Some(canon) if normalize_for_dedup(&canon) == stripped_norm => {
                (false, stripped.trim().to_string(), stripped_norm)
            }
            _ => {
                let raw_norm = normalize_for_dedup(raw);
                (true, raw.trim().to_string(), raw_norm)
            }
        };
        return Ok(ResolvedTerm::Text {
            key: TextKey { spdx_label, is_non_canonical, normalized_body },
            display_text,
            origin: TextOrigin::CratePackage(rel.clone()),
            matched_file: Some((rel.clone(), raw.clone())),
        });
    }

    if let Some(canon) = fallback_text_for_term(term, fallback_lookup) {
        let normalized_body = normalize_for_dedup(&canon);
        return Ok(ResolvedTerm::Text {
            key: TextKey { spdx_label, is_non_canonical: false, normalized_body },
            display_text: canon,
            origin: TextOrigin::VendoredFallback,
            matched_file: None,
        });
    }

    if let Some((_, _, justification)) =
        MISSING_TEXT_EXCEPTIONS.iter().find(|(c, l, _)| *c == crate_name && *l == spdx_label)
    {
        return Ok(ResolvedTerm::Exempted((*justification).to_string()));
    }

    bail!(
        "cannot source full license text for shipped crate {crate_name} {crate_version} \
         (relied on {spdx_label}): crate package has no usable text and no vendored fallback exists"
    );
}

fn fallback_text_for_term<F>(term: &LicenseTerm, fallback_lookup: &F) -> Option<String>
where
    F: Fn(&str) -> Option<&'static str>,
{
    let base = fallback_lookup(&term.id)?;
    match &term.exception {
        None => Some(base.trim_end().to_string()),
        Some(exc) => {
            let exc_text = fallback_lookup(exc)?;
            Some(format!("{}\n\n{}", base.trim_end(), exc_text.trim_end()))
        }
    }
}

fn is_third_party_bundle_file(rel: &str) -> bool {
    rel.to_ascii_lowercase().contains("third-party") || rel.to_ascii_lowercase().contains("third_party")
}

fn is_generic_license_filename(rel: &str) -> bool {
    let base = Path::new(rel).file_name().and_then(|n| n.to_str()).unwrap_or("").to_ascii_lowercase();
    matches!(base.as_str(), "license" | "license.txt" | "license.md" | "licence" | "licence.txt" | "copying")
}

fn file_hints_license(rel: &str, id: &str) -> bool {
    let lower = rel.to_ascii_lowercase();
    match id {
        "MIT" => lower.contains("mit") && !lower.contains("mit-0") && !lower.contains("mit0"),
        "MIT-0" => lower.contains("mit-0") || lower.contains("mit0"),
        "Apache-2.0" => lower.contains("apache"),
        "BSD-2-Clause" => lower.contains("bsd-2") || lower.contains("bsd2") || lower.contains("bsd"),
        "BSD-3-Clause" => lower.contains("bsd-3") || lower.contains("bsd3") || lower.contains("bsd"),
        "ISC" => lower.contains("isc"),
        "0BSD" => lower.contains("0bsd"),
        "Zlib" => lower.contains("zlib"),
        "Unlicense" => lower.contains("unlicense"),
        "CC0-1.0" => lower.contains("cc0"),
        "BSL-1.0" => lower.contains("bsl") || lower.contains("boost"),
        "Unicode-3.0" => lower.contains("unicode"),
        "Unicode-DFS-2016" => lower.contains("unicode") || lower.contains("dfs"),
        "CDLA-Permissive-2.0" => lower.contains("cdla"),
        _ => false,
    }
}

fn matches_complete_term(term: &LicenseTerm, raw: &str) -> bool {
    let norm = normalize_for_match(raw);
    if !matches_complete_license(&term.id, &norm) {
        return false;
    }
    match term.exception.as_deref() {
        None => true,
        Some("LLVM-exception") => {
            norm.contains("llvm exceptions to the apache 2.0 license")
                && norm.contains("without complying with the conditions of sections 4(a), 4(b) and 4(d)")
        }
        Some(_) => false,
    }
}

fn matches_complete_license(id: &str, norm: &str) -> bool {
    match id {
        "MIT" => {
            let has_notice_clause = norm.contains("the above copyright notice and this permission notice shall be included")
                || norm.contains(
                    "the above copyright notice and this permission notice (including the next paragraph) shall be included",
                );
            norm.contains("permission is hereby granted, free of charge, to any person obtaining")
                && has_notice_clause
                && norm.contains("the software is provided \"as is\", without warranty of any kind")
                && norm.contains("in no event shall the authors or copyright holders be liable")
        }
        "MIT-0" => {
            norm.contains("permission is hereby granted, free of charge, to any person obtaining")
                && norm.contains("the software is provided \"as is\", without warranty of any kind")
                && norm.contains("in no event shall the authors or copyright holders be liable")
                && !norm.contains("the above copyright notice and this permission notice")
        }
        "Apache-2.0" => {
            norm.contains("apache license")
                && norm.contains("version 2.0, january 2004")
                && norm.contains("terms and conditions for use, reproduction, and distribution")
                && norm.contains("end of terms and conditions")
                && norm.contains("appendix: how to apply the apache license to your work")
        }
        "BSD-2-Clause" => {
            let has_core = norm
                .contains("redistribution and use in source and binary forms, with or without modification")
                && norm.contains("redistributions of source code must retain the above copyright notice")
                && norm.contains("redistributions in binary form must reproduce the above copyright notice")
                && norm.contains("in no event shall");
            if !has_core {
                return false;
            }
            // Reject pure BSD-3-Clause files while allowing multi-component files whose
            // primary section is BSD-2-Clause followed by a separate third-party BSD-3 section.
            match (norm.find("neither the name"), norm.find("in no event shall")) {
                (None, _) => true,
                (Some(neither_pos), Some(liability_pos)) => neither_pos > liability_pos,
                _ => false,
            }
        }
        "BSD-3-Clause" => {
            norm.contains("redistribution and use in source and binary forms, with or without modification")
                && norm.contains("redistributions of source code must retain the above copyright notice")
                && norm.contains("redistributions in binary form must reproduce the above copyright notice")
                && norm.contains("neither the name")
                && norm.contains("in no event shall")
        }
        "ISC" => {
            norm.contains("permission to use, copy, modify, and/or distribute this software")
                && norm.contains(
                    "provided that the above copyright notice and this permission notice appear in all copies",
                )
                && norm.contains("the software is provided \"as is\"")
                && norm.contains("in no event shall")
        }
        "0BSD" => {
            norm.contains("permission to use, copy, modify, and/or distribute this software")
                && norm.contains("the software is provided \"as is\"")
                && norm.contains("in no event shall")
                && !norm.contains("provided that the above copyright notice")
        }
        "Zlib" => {
            norm.contains("this software is provided 'as-is', without any express or implied warranty")
                && norm.contains("permission is granted to anyone to use this software for any purpose")
                && norm.contains("this notice may not be removed or altered from any source distribution")
        }
        "Unlicense" => {
            norm.contains("this is free and unencumbered software released into the public domain")
                && norm.contains("for more information, please refer to")
        }
        "CC0-1.0" => {
            norm.contains("cc0 1.0 universal")
                && norm.contains("statement of purpose")
                && norm.contains("waiver")
                && norm.contains("limitations and disclaimers")
        }
        "BSL-1.0" => {
            norm.contains("boost software license - version 1.0")
                && norm.contains("permission is hereby granted, free of charge, to any person or organization")
                && norm.contains("the software is provided \"as is\"")
        }
        "Unicode-3.0" => {
            norm.contains("unicode license v3")
                && norm.contains("permission is hereby granted, free of charge")
                && norm.contains("the data files and software are provided \"as is\"")
        }
        "Unicode-DFS-2016" => {
            norm.contains("unicode, inc. license agreement - data files and software")
                && norm.contains("permission is hereby granted, free of charge")
                && norm.contains("the data files and software are provided \"as is\"")
        }
        "CDLA-Permissive-2.0" => {
            norm.contains("community data license agreement")
                && norm.contains("permissive")
                && norm.contains("2.0")
                && norm.contains("a data recipient may use, modify, and share the data")
        }
        _ => false,
    }
}

fn normalize_for_match(raw: &str) -> String {
    let mut cleaned = String::with_capacity(raw.len());
    for line in raw.lines() {
        let trimmed = strip_comment_prefix(line);
        cleaned.push_str(trimmed);
        cleaned.push(' ');
    }
    normalize_whitespace_and_quotes(&cleaned)
}

fn normalize_for_dedup(raw: &str) -> String {
    let mut cleaned = String::with_capacity(raw.len());
    for line in raw.lines() {
        let mut s = strip_comment_prefix(line);
        // Normalize simple list markers (`* `, `- `, `1. `, `2. `, `3. `) and markdown rules
        // so minor formatting variants of identical legal prose collapse cleanly.
        if let Some(rest) = s.strip_prefix("* ").or_else(|| s.strip_prefix("- ")) {
            s = rest.trim_start();
        }
        if s.chars().all(|c| c == '=' || c == '-') && s.len() >= 3 {
            continue;
        }
        cleaned.push_str(s);
        cleaned.push(' ');
    }
    let norm = normalize_whitespace_and_quotes(&cleaned);
    // Normalize standard Apache-2.0 appendix bracket styles (`[yyyy]` vs `{yyyy}`),
    // http vs https license URL, and numbered list prefixes in BSD/Zlib.
    norm.replace("{yyyy}", "[yyyy]")
        .replace("{name of copyright owner}", "[name of copyright owner]")
        .replace("\"{}\"", "\"[]\"")
        .replace("https://www.apache.org/licenses/", "http://www.apache.org/licenses/")
        .replace("http://www.apache.org/licenses/license-2.0", "http://www.apache.org/licenses/")
        .replace("https://unlicense.org/", "http://unlicense.org/")
        .replace("https://unlicense.org", "http://unlicense.org/")
        .replace("http://unlicense.org>", "http://unlicense.org/>")
        .replace("1. redistributions", "redistributions")
        .replace("2. redistributions", "redistributions")
        .replace("3. neither the name", "neither the name")
        .replace("1. the origin", "the origin")
        .replace("2. altered source", "altered source")
        .replace("3. this notice", "this notice")
}

fn normalize_whitespace_and_quotes(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_space = true;
    for ch in input.chars() {
        let mapped = match ch {
            '\u{2018}' | '\u{2019}' | '`' => '\'',
            '\u{201C}' | '\u{201D}' => '"',
            '\u{2013}' | '\u{2014}' => '-',
            c if c.is_whitespace() => ' ',
            c => c,
        };
        if mapped == ' ' {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            for lc in mapped.to_lowercase() {
                out.push(lc);
            }
            prev_space = false;
        }
    }
    out.trim_end().to_string()
}

fn strip_comment_prefix(line: &str) -> &str {
    let mut s = line.trim();
    loop {
        if let Some(rest) = s.strip_prefix("//") {
            s = rest.trim_start();
        } else if let Some(rest) = s.strip_prefix('#') {
            s = rest.trim_start();
        } else if let Some(rest) = s.strip_prefix('>') {
            s = rest.trim_start();
        } else {
            break;
        }
    }
    s
}

/// Strips leading per-crate copyright/title lines before the canonical license
/// body begins, solely for deduplication against the canonical license text.
fn strip_leading_header_lines(raw: &str, id: &str) -> String {
    let body_start: Option<&str> = match id {
        "MIT" => Some("permission is hereby granted, free of charge"),
        "MIT-0" => Some("mit no attribution"),
        "Apache-2.0" => Some("apache license"),
        "BSD-2-Clause" | "BSD-3-Clause" => Some("redistribution and use in source and binary forms"),
        "ISC" | "0BSD" => Some("permission to use, copy, modify"),
        "Zlib" => Some("this software is provided 'as-is'"),
        "Unlicense" => Some("this is free and unencumbered software"),
        "CC0-1.0" => Some("creative commons legal code"),
        "BSL-1.0" => Some("boost software license"),
        "CDLA-Permissive-2.0" => Some("community data license agreement"),
        _ => None,
    };

    if id == "Unicode-3.0" {
        // Unicode-3.0 places a concrete copyright line inside the header after
        // "COPYRIGHT AND PERMISSION NOTICE"; drop only concrete copyright lines
        // when comparing against the canonical body.
        return raw.lines().filter(|l| !is_concrete_copyright_line(l)).collect::<Vec<_>>().join("\n");
    }

    let Some(marker) = body_start else {
        return raw.trim().to_string();
    };

    let lines: Vec<&str> = raw.lines().collect();
    for (idx, line) in lines.iter().enumerate() {
        let low = normalize_whitespace_and_quotes(strip_comment_prefix(line));
        if low.starts_with(marker) {
            return lines[idx..].join("\n");
        }
    }
    raw.trim().to_string()
}

fn extract_copyright_lines(sources: &[(String, String)]) -> Vec<String> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut result: Vec<String> = Vec::new();
    for (_rel, content) in sources {
        let mut lines = content.lines().peekable();
        while let Some(line) = lines.next() {
            if !is_concrete_copyright_line(line) {
                continue;
            }
            let mut notice = clean_copyright_line(line);
            if notice.to_ascii_lowercase().starts_with("copyrights in ") {
                // Project-wide notices can be wrapped across physical lines.
                while let Some(next) = lines.peek() {
                    let continuation = clean_copyright_line(next);
                    if continuation.is_empty() || is_concrete_copyright_line(next) {
                        break;
                    }
                    notice.push(' ');
                    notice.push_str(&continuation);
                    lines.next();
                }
            }
            if seen.insert(notice.clone()) {
                result.push(notice);
            }
        }
    }
    result
}

fn clean_copyright_line(line: &str) -> String {
    let mut s = strip_comment_prefix(line);
    if let Some(rest) = s.strip_prefix("* ").or_else(|| s.strip_prefix("- ")) {
        s = rest.trim();
    }
    s.trim().to_string()
}

fn is_concrete_copyright_line(line: &str) -> bool {
    let cleaned = clean_copyright_line(line);
    if cleaned.is_empty() {
        return false;
    }
    let low = cleaned.to_ascii_lowercase();

    // Reject license-template placeholders such as Apache-2.0's appendix boilerplate.
    for placeholder in [
        "[yyyy]",
        "{yyyy}",
        "[year]",
        "{year}",
        "<year>",
        "[name of",
        "{name of",
        "<copyright",
        "<owner>",
        "<author>",
        "yyyy",
    ] {
        if low.contains(placeholder) {
            return false;
        }
    }

    // Reject wrapped legal prose clauses that happen to begin with "copyright".
    for prose_prefix in [
        "copyright notice",
        "copyright owner",
        "copyright holder",
        "copyright and ",
        "copyright, ",
        "copyright law",
        "copyright license",
        "copyright or ",
        "copyright symbol",
        "copyright statement",
        "copyright claim",
        "copyright infringement",
        "copyright assignment",
        "copyright interest",
        "copyright permissions",
    ] {
        if low.starts_with(prose_prefix) {
            return false;
        }
    }

    // Concrete notice starting with Copyright / © / (c) <year> / Copyrights in ...
    if low.starts_with("copyright ")
        || low.starts_with("copyright(")
        || (low.starts_with("copyright:") && !low["copyright:".len()..].trim().is_empty())
        || low.starts_with("copyright\u{00a9}")
        || low.starts_with("copyrights in ")
        || cleaned.starts_with('\u{00a9}')
        || (low.starts_with("(c) ") && low["(c) ".len()..].trim_start().starts_with(|c: char| c.is_ascii_digit()))
    {
        return true;
    }

    // Mid-line concrete copyright symbol with a year (e.g. ICU4C attribution line).
    if let Some(pos) = cleaned.find('\u{00a9}') {
        let after = &cleaned[pos + '\u{00a9}'.len_utf8()..];
        if after.trim_start().starts_with(|c: char| c.is_ascii_digit()) {
            return true;
        }
    }

    false
}

/// Returns the vendored canonical full text for an allowlisted SPDX identifier
/// or allowlisted SPDX exception.
fn vendored_text(id: &str) -> Option<&'static str> {
    match id {
        "MIT" => Some(include_str!("licenses/MIT.txt")),
        "MIT-0" => Some(include_str!("licenses/MIT-0.txt")),
        "Apache-2.0" => Some(include_str!("licenses/Apache-2.0.txt")),
        "BSD-2-Clause" => Some(include_str!("licenses/BSD-2-Clause.txt")),
        "BSD-3-Clause" => Some(include_str!("licenses/BSD-3-Clause.txt")),
        "ISC" => Some(include_str!("licenses/ISC.txt")),
        "0BSD" => Some(include_str!("licenses/0BSD.txt")),
        "Zlib" => Some(include_str!("licenses/Zlib.txt")),
        "Unlicense" => Some(include_str!("licenses/Unlicense.txt")),
        "CC0-1.0" => Some(include_str!("licenses/CC0-1.0.txt")),
        "BSL-1.0" => Some(include_str!("licenses/BSL-1.0.txt")),
        "Unicode-3.0" => Some(include_str!("licenses/Unicode-3.0.txt")),
        "Unicode-DFS-2016" => Some(include_str!("licenses/Unicode-DFS-2016.txt")),
        "CDLA-Permissive-2.0" => Some(include_str!("licenses/CDLA-Permissive-2.0.txt")),
        "LLVM-exception" => Some(include_str!("licenses/LLVM-exception.txt")),
        _ => None,
    }
}

/// Shipped third-party crates whose license has no allowed option, as
/// `name version (license)`. Empty means the binary may be published.
pub fn disallowed(metadata: &Value, root: &str) -> Result<Vec<String>> {
    let shipped = shipped_ids(metadata, root)?;
    let mut bad: Vec<String> = packages(metadata)?
        .iter()
        .filter(|p| shipped.contains(p["id"].as_str().unwrap_or_default()))
        .filter(|p| p["name"] != root && p["source"].is_string())
        .filter_map(|p| {
            let license = p["license"].as_str().unwrap_or("");
            let row = format!("{} {} ({})", p["name"].as_str()?, p["version"].as_str()?, license);
            (!license_allowed(license)).then_some(row)
        })
        .collect();
    bad.sort();
    bad.dedup();
    Ok(bad)
}

/// Evaluates an SPDX expression (`AND` binds tighter than `OR`, parentheses,
/// legacy `/` as `OR`, `WITH` exceptions checked against `ALLOWED_EXCEPTIONS`).
/// An empty expression is not allowed: a bare license file needs a human.
pub fn license_allowed(expr: &str) -> bool {
    relied_licenses(expr).is_some()
}

/// Evaluates an SPDX expression and deterministically selects the relied-on
/// allowlisted license term(s). Returns `None` if the expression is malformed
/// or has no allowed satisfaction.
///
/// Legacy `/` syntax is limited to flat `A/B/C` lists and rejected whenever
/// mixed with `AND`, `OR`, `WITH`, or parentheses. SPDX license and exception
/// identifiers match case-insensitively and normalize to canonical SPDX
/// casing; SPDX operators (`AND`, `OR`, `WITH`) must be uppercase.
pub fn relied_licenses(expr: &str) -> Option<Vec<LicenseTerm>> {
    if expr.contains('/') {
        if expr.contains('(') || expr.contains(')') {
            return None;
        }
        let mut best: Option<Vec<LicenseTerm>> = None;
        for part in expr.split('/') {
            let item = part.trim();
            if item.is_empty() || item.split_whitespace().count() != 1 {
                return None;
            }
            if item.eq_ignore_ascii_case("AND") || item.eq_ignore_ascii_case("OR") || item.eq_ignore_ascii_case("WITH")
            {
                return None;
            }
            let candidate =
                canonical_allowed_license(item).map(|id| vec![LicenseTerm { id: id.into(), exception: None }]);
            best = pick_preferred(best, candidate);
        }
        return best;
    }

    let spaced = expr.replace('(', " ( ").replace(')', " ) ");
    let tokens: Vec<&str> = spaced.split_whitespace().collect();
    if tokens.is_empty() {
        return None;
    }
    let mut pos = 0;
    let choice = parse_or(&tokens, &mut pos)?;
    if pos != tokens.len() {
        return None;
    }
    choice
}

fn canonical_allowed_license(token: &str) -> Option<&'static str> {
    ALLOWED.iter().copied().find(|id| id.eq_ignore_ascii_case(token))
}

fn canonical_allowed_exception(base: &str, token: &str) -> Option<&'static str> {
    ALLOWED_EXCEPTIONS.iter().copied().find(|(b, e)| *b == base && e.eq_ignore_ascii_case(token)).map(|(_, e)| e)
}

/// Inner parser returns:
/// - `None` on syntax error
/// - `Some(None)` on syntactically valid expression that is disallowed
/// - `Some(Some(terms))` on allowed satisfaction with deterministically chosen terms
fn parse_or(t: &[&str], pos: &mut usize) -> Option<Option<Vec<LicenseTerm>>> {
    let mut best = parse_and(t, pos)?;
    while t.get(*pos) == Some(&"OR") {
        *pos += 1;
        let rhs = parse_and(t, pos)?;
        best = pick_preferred(best, rhs);
    }
    Some(best)
}

fn parse_and(t: &[&str], pos: &mut usize) -> Option<Option<Vec<LicenseTerm>>> {
    let mut acc = parse_term(t, pos)?;
    while t.get(*pos) == Some(&"AND") {
        *pos += 1;
        let rhs = parse_term(t, pos)?;
        acc = match (acc, rhs) {
            (Some(mut a), Some(b)) => {
                a.extend(b);
                a.sort();
                a.dedup();
                Some(a)
            }
            _ => None,
        };
    }
    Some(acc)
}

fn parse_term(t: &[&str], pos: &mut usize) -> Option<Option<Vec<LicenseTerm>>> {
    let token = *t.get(*pos)?;
    if matches!(token, "OR" | "AND" | "WITH" | ")") {
        return None;
    }
    *pos += 1;
    if token == "(" {
        let inner = parse_or(t, pos)?;
        (t.get(*pos) == Some(&")")).then(|| *pos += 1)?;
        return Some(inner);
    }
    let exception = if t.get(*pos) == Some(&"WITH") {
        *pos += 1;
        let exc = *t.get(*pos)?;
        if matches!(exc, "OR" | "AND" | "WITH" | "(" | ")") {
            return None;
        }
        *pos += 1;
        Some(exc)
    } else {
        None
    };

    let Some(canon_base) = canonical_allowed_license(token) else {
        return Some(None);
    };
    let canon_exc = match exception {
        None => None,
        Some(e) => match canonical_allowed_exception(canon_base, e) {
            Some(ce) => Some(ce.to_string()),
            None => return Some(None),
        },
    };
    Some(Some(vec![LicenseTerm { id: canon_base.to_string(), exception: canon_exc }]))
}

fn pick_preferred(a: Option<Vec<LicenseTerm>>, b: Option<Vec<LicenseTerm>>) -> Option<Vec<LicenseTerm>> {
    match (a, b) {
        (Some(x), Some(y)) => {
            if branch_rank(&x) <= branch_rank(&y) {
                Some(x)
            } else {
                Some(y)
            }
        }
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn branch_rank(terms: &[LicenseTerm]) -> (usize, bool, Vec<usize>) {
    let has_exception = terms.iter().any(|t| t.exception.is_some());
    let mut ranks: Vec<usize> = terms.iter().map(|t| license_preference(&t.id)).collect();
    ranks.sort_unstable();
    (terms.len(), has_exception, ranks)
}

fn license_preference(id: &str) -> usize {
    match id {
        "MIT" => 0,
        "MIT-0" => 1,
        "0BSD" => 2,
        "ISC" => 3,
        "BSD-2-Clause" => 4,
        "BSD-3-Clause" => 5,
        "Zlib" => 6,
        "Unlicense" => 7,
        "CC0-1.0" => 8,
        "BSL-1.0" => 9,
        "Apache-2.0" => 10,
        "Unicode-3.0" => 11,
        "Unicode-DFS-2016" => 12,
        "CDLA-Permissive-2.0" => 13,
        _ => usize::MAX,
    }
}

fn packages(metadata: &Value) -> Result<&Vec<Value>> {
    metadata["packages"].as_array().context("cargo metadata has no packages")
}

fn is_proc_macro(package: &Value) -> bool {
    package["targets"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|t| t["kind"].as_array().into_iter().flatten())
        .any(|k| k == "proc-macro")
}

/// Walks the resolve graph from `root` along normal (non-build, non-dev)
/// edges. Proc-macros run in the compiler, so neither they nor their own
/// dependencies end up in the binary.
fn shipped_ids(metadata: &Value, root: &str) -> Result<BTreeSet<String>> {
    let proc_macros: BTreeSet<&str> =
        packages(metadata)?.iter().filter(|p| is_proc_macro(p)).filter_map(|p| p["id"].as_str()).collect();
    let root_id = packages(metadata)?
        .iter()
        .find(|p| p["name"] == root)
        .and_then(|p| p["id"].as_str())
        .with_context(|| format!("{root} not in cargo metadata"))?
        .to_string();
    let nodes: HashMap<&str, &Value> = metadata["resolve"]["nodes"]
        .as_array()
        .context("cargo metadata has no resolve graph")?
        .iter()
        .filter_map(|n| Some((n["id"].as_str()?, n)))
        .collect();

    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from([root_id]);
    while let Some(id) = queue.pop_front() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let Some(node) = nodes.get(id.as_str()) else { continue };
        for dep in node["deps"].as_array().into_iter().flatten() {
            let normal = dep["dep_kinds"].as_array().into_iter().flatten().any(|k| k["kind"].is_null());
            match dep["pkg"].as_str() {
                Some(pkg) if normal && !proc_macros.contains(pkg) => queue.push_back(pkg.to_string()),
                _ => {}
            }
        }
    }
    Ok(seen)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    const SAMPLE_MIT: &str = "\
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the \"Software\"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED \"AS IS\", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
";

    const SAMPLE_BSD2: &str = "\
Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS \"AS IS\"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
";

    const SAMPLE_BSD3: &str = "\
Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.
3. Neither the name of the copyright holder nor the names of its contributors
   may be used to endorse or promote products derived from this software
   without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS \"AS IS\"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
";

    const SAMPLE_APACHE_WITH_APPENDIX: &str = "\
                                 Apache License
                           Version 2.0, January 2004
                        http://www.apache.org/licenses/

   TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION

   1. Definitions.
      \"License\" shall mean the terms and conditions for use, reproduction,
      and distribution as defined by Sections 1 through 9 of this document.

   4. Redistribution.
      (c) You must retain, in the Source form of any Derivative Works
          that You distribute, all copyright, patent, trademark, and
          attribution notices from the Source form of the Work.

   END OF TERMS AND CONDITIONS

   APPENDIX: How to apply the Apache License to your work.

      Copyright [yyyy] [name of copyright owner]

      Licensed under the Apache License, Version 2.0 (the \"License\");
      you may not use this file except in compliance with the License.
";

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("litchat-xtask-test-{}-{}-{n}", std::process::id(), label));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn crate_dir(&self, name: &str) -> PathBuf {
            let dir = self.path.join(name);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("Cargo.toml"), format!("[package]\nname = \"{name}\"\n")).unwrap();
            dir
        }

        fn write_file(dir: &Path, rel: &str, content: &str) {
            let target = dir.join(rel);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(target, content).unwrap();
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn pkg_entry(
        id: &str,
        name: &str,
        version: &str,
        license: Option<&str>,
        license_file: Option<&str>,
        repository: Option<&str>,
        manifest_dir: &Path,
    ) -> Value {
        json!({
            "id": id,
            "name": name,
            "version": version,
            "license": license,
            "license_file": license_file,
            "repository": repository,
            "authors": ["Do Not Invent <author@example.com>"],
            "source": "registry+https://github.com/rust-lang/crates.io-index",
            "manifest_path": manifest_dir.join("Cargo.toml").to_string_lossy().to_string(),
        })
    }

    fn sample() -> Value {
        json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null},
                {"id": "a", "name": "alpha", "version": "1.0.0", "license": "MIT OR Apache-2.0", "repository": "https://example.com/alpha"},
                {"id": "b", "name": "beta", "version": "2.0.0", "license": null, "license_file": "LICENSE", "repository": null},
                {"id": "build", "name": "cc", "version": "1.2.0", "license": "MIT", "repository": null},
                {"id": "dev", "name": "proptest", "version": "1.0.0", "license": "MIT", "repository": null},
                {"id": "pm", "name": "serde_derive", "version": "1.0.0", "license": "MIT", "repository": null,
                 "targets": [{"kind": ["proc-macro"]}]},
                {"id": "syn", "name": "syn", "version": "2.0.0", "license": "MIT", "repository": null}
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "a", "dep_kinds": [{"kind": null}]},
                    {"pkg": "build", "dep_kinds": [{"kind": "build"}]},
                    {"pkg": "dev", "dep_kinds": [{"kind": "dev"}]},
                    {"pkg": "pm", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "a", "deps": [{"pkg": "b", "dep_kinds": [{"kind": null}]}]},
                {"id": "b", "deps": []},
                {"id": "build", "deps": []},
                {"id": "dev", "deps": []},
                {"id": "pm", "deps": [{"pkg": "syn", "dep_kinds": [{"kind": null}]}]},
                {"id": "syn", "deps": []}
            ]}
        })
    }

    #[test]
    fn takes_license_text_from_crate_package_directory_and_filters_graph() {
        let tmp = TempDir::new("crate-file");
        let app_dir = tmp.crate_dir("litchat-app");
        let alpha_dir = tmp.crate_dir("alpha");
        let cc_dir = tmp.crate_dir("cc");
        let dev_dir = tmp.crate_dir("proptest");
        let pm_dir = tmp.crate_dir("serde_derive");
        let syn_dir = tmp.crate_dir("syn");
        TempDir::write_file(
            &alpha_dir,
            "LICENSE-MIT",
            &format!("Copyright (c) 2024 Alpha Contributors\n\n{SAMPLE_MIT}"),
        );

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("a", "alpha", "1.0.0", Some("MIT OR Apache-2.0"), None, Some("https://example.com/alpha"), &alpha_dir),
                pkg_entry("build", "cc", "1.2.0", Some("MIT"), None, None, &cc_dir),
                pkg_entry("dev", "proptest", "1.0.0", Some("MIT"), None, None, &dev_dir),
                {"id": "pm", "name": "serde_derive", "version": "1.0.0", "license": "MIT", "repository": null,
                 "targets": [{"kind": ["proc-macro"]}],
                 "manifest_path": pm_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("syn", "syn", "2.0.0", Some("MIT"), None, None, &syn_dir)
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "a", "dep_kinds": [{"kind": null}]},
                    {"pkg": "build", "dep_kinds": [{"kind": "build"}]},
                    {"pkg": "dev", "dep_kinds": [{"kind": "dev"}]},
                    {"pkg": "pm", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "a", "deps": []},
                {"id": "build", "deps": []},
                {"id": "dev", "deps": []},
                {"id": "pm", "deps": [{"pkg": "syn", "dep_kinds": [{"kind": null}]}]},
                {"id": "syn", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains("alpha 1.0.0"), "crate entry missing:\n{text}");
        assert!(text.contains("relied on:   MIT"), "relied-on choice not explicit:\n{text}");
        assert!(text.contains("MIT OR Apache-2.0"), "declared SPDX expression missing:\n{text}");
        assert!(text.contains("https://example.com/alpha"), "repository missing:\n{text}");
        assert!(text.contains("Copyright (c) 2024 Alpha Contributors"), "copyright missing:\n{text}");
        assert!(text.contains("sourced from crate package: LICENSE-MIT"), "crate source not stated:\n{text}");
        assert!(text.contains("Permission is hereby granted, free of charge"), "MIT body missing:\n{text}");
        assert!(text.contains("THE SOFTWARE IS PROVIDED \"AS IS\""), "MIT warranty missing:\n{text}");
        assert!(
            text.contains("IN NO EVENT SHALL THE\nAUTHORS OR COPYRIGHT HOLDERS BE LIABLE"),
            "MIT liability paragraph from crate package missing:\n{text}"
        );
        assert!(!text.contains("litchat-app"), "workspace crate listed");
        assert!(!text.contains("cc 1.2.0"), "build dependency listed");
        assert!(!text.contains("proptest"), "dev dependency listed");
        assert!(!text.contains("serde_derive"), "proc-macro listed");
        assert!(!text.contains("syn 2.0.0"), "proc-macro dependency listed");
    }

    #[test]
    fn discovers_license_text_in_nested_licenses_directory() {
        let tmp = TempDir::new("nested-dir");
        let app_dir = tmp.crate_dir("litchat-app");
        let nested_dir = tmp.crate_dir("nested");
        TempDir::write_file(
            &nested_dir,
            "licenses/BSD-2-Clause.txt",
            &format!("Copyright (c) 2024 Nested Corp\n\n{SAMPLE_BSD2}"),
        );

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("n", "nested", "1.0.0", Some("BSD-2-Clause"), None, None, &nested_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "n", "dep_kinds": [{"kind": null}]}]},
                {"id": "n", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains("sourced from crate package: licenses/BSD-2-Clause.txt"), "{text}");
        assert!(text.contains("Copyright (c) 2024 Nested Corp"), "{text}");
        assert!(text.contains("Redistribution and use in source and binary forms"), "{text}");
    }

    #[test]
    fn falls_back_to_vendored_canonical_text_when_crate_ships_no_license_file() {
        let tmp = TempDir::new("fallback");
        let app_dir = tmp.crate_dir("litchat-app");
        let bare_dir = tmp.crate_dir("bare");

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("b", "bare", "1.2.3", Some("MIT"), None, None, &bare_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "b", "dep_kinds": [{"kind": null}]}]},
                {"id": "b", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains("vendored canonical fallback"), "fallback not marked:\n{text}");
        assert!(text.contains("no copyright notice shipped in crate package"), "missing copyright not stated:\n{text}");
        assert!(!text.contains("Do Not Invent"), "invented copyright holder from Cargo authors:\n{text}");
        assert!(text.contains("Permission is hereby granted, free of charge"), "vendored MIT missing:\n{text}");
        assert!(text.contains("THE SOFTWARE IS PROVIDED \"AS IS\""), "vendored MIT warranty missing:\n{text}");
    }

    #[test]
    fn includes_notice_files_verbatim() {
        let tmp = TempDir::new("notice-verbatim");
        let app_dir = tmp.crate_dir("litchat-app");
        let noticer_dir = tmp.crate_dir("noticer");
        let notice_body = "Noticer Product\nCopyright 2024 Noticer Foundation\n\nIncludes Foo component by Jane Doe.\n";
        TempDir::write_file(&noticer_dir, "LICENSE", SAMPLE_APACHE_WITH_APPENDIX);
        TempDir::write_file(&noticer_dir, "NOTICE", notice_body);

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("n", "noticer", "0.5.0", Some("Apache-2.0"), None, Some("https://example.com/noticer"), &noticer_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "n", "dep_kinds": [{"kind": null}]}]},
                {"id": "n", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains(notice_body.trim_end()), "NOTICE file not included verbatim:\n{text}");
        assert!(text.contains("Copyright 2024 Noticer Foundation"), "NOTICE copyright missing:\n{text}");
    }

    #[test]
    fn preserves_wrapped_project_copyright_notices() {
        let file = "Copyrights in the Rand project are retained by their contributors. No\n\
                    copyright assignment is required to contribute to the Rand project.\n\
                    \nFor full authorship information, see the version control history.";
        assert_eq!(
            extract_copyright_lines(&[("COPYRIGHT".to_string(), file.to_string())]),
            ["Copyrights in the Rand project are retained by their contributors. No copyright assignment is required to contribute to the Rand project."]
        );
    }

    #[test]
    fn extracts_copyright_lines_without_inventing_holders_or_templates() {
        let tmp = TempDir::new("copyrights");
        let app_dir = tmp.crate_dir("litchat-app");
        let holder_dir = tmp.crate_dir("holder");
        let tmpl_dir = tmp.crate_dir("template-only");
        TempDir::write_file(
            &holder_dir,
            "LICENSE",
            &format!(
                "Copyright (c) 2021 Alice Example\n// Copyright 2022-2024 Bob Example\n(C) 2024 Carol Org\ncopyright:\n\n{SAMPLE_BSD3}"
            ),
        );
        TempDir::write_file(&tmpl_dir, "LICENSE", SAMPLE_APACHE_WITH_APPENDIX);

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("h", "holder", "1.0.0", Some("BSD-3-Clause"), None, None, &holder_dir),
                pkg_entry("t", "template-only", "1.0.0", Some("Apache-2.0"), None, None, &tmpl_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "h", "dep_kinds": [{"kind": null}]},
                    {"pkg": "t", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "h", "deps": []},
                {"id": "t", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains("Copyright (c) 2021 Alice Example"), "{text}");
        assert!(text.contains("Copyright 2022-2024 Bob Example"), "{text}");
        assert!(text.contains("(C) 2024 Carol Org"), "{text}");
        let holder_section = text.split("holder 1.0.0").nth(1).and_then(|s| s.split("\n\n").next()).unwrap_or("");
        assert!(!holder_section.lines().any(|l| l.trim() == "copyright:"), "bare heading leaked:\n{holder_section}");
        let tmpl_section = text.split("template-only 1.0.0").nth(1).and_then(|s| s.split("\n\n").next()).unwrap_or("");
        assert!(tmpl_section.contains("no copyright notice shipped in crate package"), "{tmpl_section}");
        assert!(!tmpl_section.contains("[yyyy]"), "template placeholder leaked into copyright:\n{tmpl_section}");
        assert!(!tmpl_section.contains("You must retain"), "Apache 4(c) clause leaked into copyright:\n{tmpl_section}");
        assert!(!text.contains("Do Not Invent"), "invented holder from Cargo authors:\n{text}");
    }

    #[test]
    fn deduplicates_identical_license_texts_across_crates() {
        let tmp = TempDir::new("dedup");
        let app_dir = tmp.crate_dir("litchat-app");
        let one_dir = tmp.crate_dir("one");
        let two_dir = tmp.crate_dir("two");
        TempDir::write_file(&one_dir, "LICENSE-MIT", &format!("Copyright (c) 2023 One Inc.\n\n{SAMPLE_MIT}"));
        TempDir::write_file(&two_dir, "LICENSE-MIT", &format!("Copyright (c) 2024 Two LLC.\n\n{SAMPLE_MIT}"));

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("1", "one", "1.0.0", Some("MIT"), None, None, &one_dir),
                pkg_entry("2", "two", "2.0.0", Some("Apache-2.0 OR MIT"), None, None, &two_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "1", "dep_kinds": [{"kind": null}]},
                    {"pkg": "2", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "1", "deps": []},
                {"id": "2", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        assert!(text.contains("Copyright (c) 2023 One Inc."), "{text}");
        assert!(text.contains("Copyright (c) 2024 Two LLC."), "{text}");
        let mit_count = text.matches("Permission is hereby granted, free of charge").count();
        assert_eq!(mit_count, 1, "MIT license text was not deduplicated (found {mit_count}):\n{text}");
    }

    #[test]
    fn produces_deterministic_output_across_shuffled_runs() {
        let tmp = TempDir::new("deterministic");
        let app_dir = tmp.crate_dir("litchat-app");
        let a_dir = tmp.crate_dir("alpha");
        let z_dir = tmp.crate_dir("zeta");
        TempDir::write_file(&a_dir, "LICENSE", &format!("Copyright (c) 2024 Alpha\n\n{SAMPLE_MIT}"));
        TempDir::write_file(&z_dir, "LICENSE", &format!("Copyright (c) 2024 Zeta\n\n{SAMPLE_BSD2}"));

        let meta1 = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("a", "alpha", "1.0.0", Some("MIT"), None, Some("https://example.com/a"), &a_dir),
                pkg_entry("z", "zeta", "0.1.0", Some("BSD-2-Clause"), None, Some("https://example.com/z"), &z_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "a", "dep_kinds": [{"kind": null}]},
                    {"pkg": "z", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "a", "deps": []},
                {"id": "z", "deps": []}
            ]}
        });

        let meta2 = json!({
            "workspace_members": ["app"],
            "packages": [
                pkg_entry("z", "zeta", "0.1.0", Some("BSD-2-Clause"), None, Some("https://example.com/z"), &z_dir),
                pkg_entry("a", "alpha", "1.0.0", Some("MIT"), None, Some("https://example.com/a"), &a_dir),
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
            ],
            "resolve": {"nodes": [
                {"id": "z", "deps": []},
                {"id": "a", "deps": []},
                {"id": "app", "deps": [
                    {"pkg": "z", "dep_kinds": [{"kind": null}]},
                    {"pkg": "a", "dep_kinds": [{"kind": null}]}
                ]}
            ]}
        });

        let run1 = render(&meta1, "litchat-app").unwrap();
        let run2 = render(&meta2, "litchat-app").unwrap();
        assert_eq!(run1, run2, "output is not deterministic across runs");
        assert!(run1.contains("relied on:   MIT"), "{run1}");
    }

    #[test]
    fn fails_closed_when_license_cannot_be_sourced() {
        let tmp = TempDir::new("fail-closed");
        let app_dir = tmp.crate_dir("litchat-app");
        let bad_dir = tmp.crate_dir("mystery");

        let meta_bare = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("m", "mystery", "0.1.0", None, Some("LICENSE"), None, &bad_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "m", "dep_kinds": [{"kind": null}]}]},
                {"id": "m", "deps": []}
            ]}
        });
        let err = render(&meta_bare, "litchat-app").expect_err("bare license_file crate must fail closed");
        assert!(err.to_string().contains("mystery"), "error should name crate: {err}");

        let meta_disallowed = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("m", "mystery", "0.1.0", Some("MPL-2.0"), None, None, &bad_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "m", "dep_kinds": [{"kind": null}]}]},
                {"id": "m", "deps": []}
            ]}
        });
        let err = render(&meta_disallowed, "litchat-app").expect_err("disallowed license must fail closed");
        assert!(err.to_string().contains("mystery"), "error should name crate: {err}");

        let meta_missing_text = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("m", "mystery", "0.1.0", Some("MIT"), None, None, &bad_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "m", "dep_kinds": [{"kind": null}]}]},
                {"id": "m", "deps": []}
            ]}
        });
        let err = render_with_fallback(&meta_missing_text, "litchat-app", |_| None)
            .expect_err("missing crate file and missing vendored fallback must fail closed");
        assert!(err.to_string().contains("mystery"), "error should name crate: {err}");
        assert!(err.to_string().contains("MIT"), "error should name license: {err}");
    }

    #[test]
    fn every_allowlisted_license_and_exception_has_complete_vendored_text() {
        for id in ALLOWED {
            let text = vendored_text(id).unwrap_or_else(|| panic!("missing vendored text for {id}"));
            let norm = normalize_for_match(text);
            assert!(matches_complete_license(id, &norm), "vendored text for {id} failed completeness check");
        }
        for &(base, exc) in ALLOWED_EXCEPTIONS {
            assert!(ALLOWED.contains(&base), "exception base {base} must be allowlisted");
            assert!(vendored_text(exc).is_some(), "missing vendored text for exception {exc}");
        }
    }

    #[test]
    fn spdx_expressions_need_one_permissive_option() {
        for ok in [
            "MIT",
            "MIT OR Apache-2.0",
            "MIT/Apache-2.0",
            "Apache-2.0 AND ISC",
            "Apache-2.0 WITH LLVM-exception OR MIT",
            "(MIT OR Apache-2.0) AND Unicode-3.0",
            "Apache-2.0 OR GPL-2.0-only",
        ] {
            assert!(license_allowed(ok), "{ok}");
        }
        for bad in [
            "",
            "MPL-2.0",
            "GPL-3.0-only",
            "MIT AND LGPL-2.1",
            "(MIT",
            "MIT OR",
            "MIT WITH Unknown-exception",
            "MIT WITH",
        ] {
            assert!(!license_allowed(bad), "{bad}");
        }
    }

    #[test]
    fn copyleft_and_bare_license_files_block_dist() {
        let mut meta = sample();
        for p in meta["packages"].as_array_mut().unwrap() {
            p["source"] = json!("registry+https://github.com/rust-lang/crates.io-index");
        }
        meta["packages"][1]["license"] = json!("MPL-2.0");
        let bad = disallowed(&meta, "litchat-app").unwrap();
        assert_eq!(bad, ["alpha 1.0.0 (MPL-2.0)", "beta 2.0.0 ()"]);
    }

    #[test]
    fn accepts_mit_next_paragraph_variant_and_falls_back_on_broken_stub_file() {
        let tmp = TempDir::new("mit-variant-stub");
        let app_dir = tmp.crate_dir("litchat-app");
        let variant_dir = tmp.crate_dir("x11-mit");
        let stub_dir = tmp.crate_dir("stub-mit");
        let variant_mit = SAMPLE_MIT.replace(
            "this permission notice shall be included",
            "this permission notice (including the next paragraph) shall be included",
        );
        TempDir::write_file(&variant_dir, "LICENSE-MIT", &format!("Copyright (c) 2024 Variant\n\n{variant_mit}"));
        TempDir::write_file(&stub_dir, "LICENSE-MIT", "../LICENSE-MIT\n");

        let meta = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("v", "x11-mit", "1.0.0", Some("MIT"), None, None, &variant_dir),
                pkg_entry("s", "stub-mit", "1.0.0", Some("MIT"), None, None, &stub_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [
                    {"pkg": "v", "dep_kinds": [{"kind": null}]},
                    {"pkg": "s", "dep_kinds": [{"kind": null}]}
                ]},
                {"id": "v", "deps": []},
                {"id": "s", "deps": []}
            ]}
        });

        let text = render(&meta, "litchat-app").unwrap();
        let variant_section = text.split("x11-mit 1.0.0").nth(1).and_then(|s| s.split("\n\n").next()).unwrap_or("");
        assert!(variant_section.contains("sourced from crate package: LICENSE-MIT"), "{variant_section}");
        assert!(text.contains("(including the next paragraph)"), "{text}");

        let stub_section = text.split("stub-mit 1.0.0").nth(1).and_then(|s| s.split("\n\n").next()).unwrap_or("");
        assert!(stub_section.contains("vendored canonical fallback"), "{stub_section}");
        assert!(!text.contains("../LICENSE-MIT"), "broken symlink stub leaked into license texts:\n{text}");
    }

    #[test]
    fn rejects_slash_mixed_with_spdx_operators_and_binds_llvm_exception() {
        for bad in [
            "GPL-3.0 AND MIT/Apache-2.0",
            "(MIT/Apache-2.0) AND ISC",
            "MIT OR Apache-2.0/BSD-2-Clause",
            "MIT/Apache-2.0 WITH LLVM-exception",
            "MIT/",
            "/MIT",
            "MIT WITH LLVM-exception",
            "BSD-3-Clause WITH LLVM-exception",
            "MIT or Apache-2.0",
            "MIT and ISC",
            "Apache-2.0 with LLVM-exception",
        ] {
            assert!(!license_allowed(bad), "expression must be rejected: {bad}");
        }

        let mit_lower = relied_licenses("mit").expect("lowercase SPDX ID should normalize to MIT");
        assert_eq!(mit_lower, vec![LicenseTerm { id: "MIT".into(), exception: None }]);

        let apache_exc = relied_licenses("apache-2.0 WITH llvm-exception")
            .expect("case-insensitive Apache-2.0 WITH LLVM-exception should be accepted");
        assert_eq!(apache_exc, vec![LicenseTerm { id: "Apache-2.0".into(), exception: Some("LLVM-exception".into()) }]);

        let slash_lower = relied_licenses("apache-2.0/mit").expect("flat lowercase slash list should normalize");
        assert_eq!(slash_lower, vec![LicenseTerm { id: "MIT".into(), exception: None }]);
    }

    #[test]
    fn rejects_non_utf8_and_deep_nested_license_files_in_crate_packages() {
        let tmp = TempDir::new("notices-utf8-depth");
        let app_dir = tmp.crate_dir("litchat-app");

        let bad_utf8_dir = tmp.crate_dir("latin1-crate");
        fs::write(bad_utf8_dir.join("NOTICE"), b"Copyright \xa9 2026 Author\n").unwrap();
        let meta_utf8 = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("u", "latin1-crate", "1.0.0", Some("MIT"), None, None, &bad_utf8_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "u", "dep_kinds": [{"kind": null}]}]},
                {"id": "u", "deps": []}
            ]}
        });
        let err = render(&meta_utf8, "litchat-app").expect_err("non-UTF-8 NOTICE must fail closed");
        assert!(err.to_string().to_ascii_lowercase().contains("utf-8"), "unexpected error: {err}");

        let deep_dir = tmp.crate_dir("deep-crate");
        let mut nested = deep_dir.join("licenses");
        for i in 0..10 {
            nested = nested.join(format!("d{i}"));
        }
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("LICENSE-MIT"), SAMPLE_MIT).unwrap();
        let meta_deep = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("d", "deep-crate", "1.0.0", Some("MIT"), None, None, &deep_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "d", "dep_kinds": [{"kind": null}]}]},
                {"id": "d", "deps": []}
            ]}
        });
        let err = render(&meta_deep, "litchat-app").expect_err("excessive nested license depth must fail closed");
        assert!(err.to_string().to_ascii_lowercase().contains("depth"), "unexpected error: {err}");
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinks_and_symlink_loops_in_crate_packages() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new("notices-symlinks");
        let app_dir = tmp.crate_dir("litchat-app");
        let secret = tmp.path.join("outside-secret.txt");
        fs::write(&secret, "TOP-SECRET-CONTENT\n").unwrap();

        // Top-level NOTICE symlink
        let sym_notice_dir = tmp.crate_dir("sym-notice");
        symlink(&secret, sym_notice_dir.join("NOTICE")).unwrap();
        let meta_notice = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("s", "sym-notice", "1.0.0", Some("MIT"), None, None, &sym_notice_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "s", "dep_kinds": [{"kind": null}]}]},
                {"id": "s", "deps": []}
            ]}
        });
        let err = render(&meta_notice, "litchat-app").expect_err("symlinked NOTICE must fail closed");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");

        // Nested directory symlink loop under licenses/
        let sym_loop_dir = tmp.crate_dir("sym-loop");
        fs::create_dir_all(sym_loop_dir.join("licenses")).unwrap();
        symlink(".", sym_loop_dir.join("licenses/loop")).unwrap();
        let meta_loop = json!({
            "workspace_members": ["app"],
            "packages": [
                {"id": "app", "name": "litchat-app", "version": "0.2.0", "license": "MIT", "repository": null,
                 "manifest_path": app_dir.join("Cargo.toml").to_string_lossy().to_string()},
                pkg_entry("l", "sym-loop", "1.0.0", Some("MIT"), None, None, &sym_loop_dir),
            ],
            "resolve": {"nodes": [
                {"id": "app", "deps": [{"pkg": "l", "dep_kinds": [{"kind": null}]}]},
                {"id": "l", "deps": []}
            ]}
        });
        let err = render(&meta_loop, "litchat-app").expect_err("symlink loop in licenses/ must fail closed");
        assert!(err.to_string().to_ascii_lowercase().contains("symlink"), "unexpected error: {err}");
    }

    #[test]
    fn reads_app_version() {
        assert_eq!(package_version(&sample(), "litchat-app").unwrap(), "0.2.0");
    }
}
