# Building and packaging LitChat

LitChat uses a Cargo workspace. The app package builds the `litchat` executable; the other crates are internal libraries. The `litchat-xtask` package builds the portable distribution. The workspace is intentionally `publish = false`: a GitHub release ships binaries rather than publishing these internal crates to crates.io.

Published archives are built by the `release` workflow on GitHub-hosted runners (`windows-latest` and `ubuntu-24.04`). The Linux archive needs glibc 2.39 or later, and the workflow fails if the binary requires a newer glibc symbol version. Local builds in "Prepare and test" and "Portable archives" are for inspection, rehearsal, and learning the packaging, never to upload as a release.

## Prepare and test

Use a supported stable Rust toolchain (the workspace declares 1.90; the supplied review toolchain is 1.100.1), and the platform dependencies in [LINUX.md](LINUX.md) or [WINDOWS.md](WINDOWS.md). From the repository root:

```sh
cargo metadata --locked --no-deps --format-version 1
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --release -p litchat-app
```

`Cargo.lock` fixes dependency versions. `--locked` refuses an unexpected lockfile update. For an offline build, use an already populated Cargo registry/cache or vendor dependencies on an online machine; the Rust compiler alone is not sufficient. Do not generate a new lockfile merely to bypass a missing cache.

## Portable archives

Linux: `bash scripts/build-linux.sh` creates `dist/linux/litchat`. Windows: `powershell -File scripts/build-windows.ps1` creates `dist/windows/litchat.exe`. Each script runs tests, builds, and uses `litchat-xtask` to copy the binary, write the checksum and provenance manifest, enforce the dependency license policy, and ship `LICENSE` and `THIRD-PARTY-NOTICES.txt`. For every crate linked into the binary, `THIRD-PARTY-NOTICES.txt` carries the crate name, version, license relied on, repository, copyright notices, full text of that license, and any `NOTICE` files verbatim.

Inspect the output directory before archiving; use a fresh `dist` directory for each build to avoid including unrelated stale files. On Linux:

```sh
(cd dist/linux && sha256sum -c litchat.sha256)
tar -C dist/linux -czf litchat-0.2.0-linux-x86_64.tar.gz .
sha256sum litchat-0.2.0-linux-x86_64.tar.gz
```

On Windows, from the repository root in PowerShell:

```powershell
Get-FileHash dist/windows/litchat.exe -Algorithm SHA256
Get-Content dist/windows/litchat.exe.sha256
Compress-Archive -Path dist/windows/* -DestinationPath litchat-0.2.0-windows-x86_64.zip
Get-FileHash litchat-0.2.0-windows-x86_64.zip -Algorithm SHA256
```

The workspace minimum is declared, not a claim that every locked dependency was tested on that minimum. The checksum establishes that bytes match a published artifact, not that the code is trusted or signed. The provenance JSON describes the local build (commit, dirty status, host target, compiler, timestamp, size and hash). Build from a clean checkout and verify that the target matches the platform; the helper checks the host binary name, refuses symlinks, and is intended for native builds. The Windows executable is not Authenticode-signed by this workflow.

## First release rehearsal

1. Push the `develop` branch to the existing Witchat repository when ready. Do not push LitChat commits to upstream Witchat or to upstream PR branches; the repository itself stays Witchat.
2. Run CI on Linux and Windows. Run the `release` workflow manually (`workflow_dispatch`) to rehearse. On commits carrying this workflow, a manual run never creates or edits a GitHub release, even when started from a tag (do not dispatch against the inherited `v0.1.0` tag, whose older workflow lacks this guard); the `prepare` job uploads the `litchat-release-rehearsal` artifact (`litchat-rehearsal-windows-x86_64.zip`, `litchat-rehearsal-linux-x86_64.tar.gz`, `SHA256SUMS.txt`, and `NOTES.md`). Every workflow and job runs with `contents: read` except the tag-push-only `draft` job, which holds `contents: write`.
3. Download and inspect both archives. Verify archive and binary hashes, `LICENSE`, `THIRD-PARTY-NOTICES.txt` (name, version, license relied on, repository, copyright notices, full license texts, and verbatim `NOTICE` files for every linked crate), JSON provenance, app name and version, icons, fresh data paths, startup entry, and notification identity. Exercise the GUI, `--diag`, supervised hello/shutdown, and real radio flows with the corresponding device/controller.
4. Once qualified, update the `0.2.0 (unreleased)` changelog heading to the release date, commit it, and push the clean tag `litchat-v0.2.0`. LitChat release tags use the `litchat-v<version>` namespace; bare `v*` tags do not trigger this workflow and the inherited upstream `v0.1.0` tag is not a LitChat release. Pushing `litchat-v0.2.0` checks that the tag matches `litchat-v<crate-version>` and the changelog is dated, then creates a draft GitHub release titled `LitChat 0.2.0` with `litchat-0.2.0-windows-x86_64.zip`, `litchat-0.2.0-linux-x86_64.tar.gz`, and `SHA256SUMS.txt`.
5. Inspect the draft and publish manually. Preserve the commit and checksums used for qualification.

If you want to practice without publishing, stop at the rehearsal step. Source patches and Git bundles are not compiled release archives.

The icon source is `scripts/generate-brand-assets.py`. Regeneration is optional and requires Python with Pillow; normal Cargo builds use the committed PNG and ICO.
