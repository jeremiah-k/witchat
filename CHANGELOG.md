# Changelog

## 0.2.0 (2026-12-08)

LitChat is a fork of Witchat. It aims to be Bitchat compatible and is designed for headless use with MEDRE.

- Rename the desktop, command-line, headless backend, Rust workspace, and release artifacts to LitChat.
- Retain protocol, native BLE lifecycle, supervised public mesh, and opt-in public file transfer behavior.
- Isolate application data, credentials, and startup entries from Witchat. Bitchat wire formats and headless JSON version remain unchanged.
- Use the `litchat-v<version>` release tag namespace (for example `litchat-v0.2.0`) with draft release title `LitChat <version>` on the `develop` branch of the Witchat repository; the inherited upstream `v0.1.0` tag is not a LitChat release.
- Keep manual release workflow rehearsals (`workflow_dispatch`) on commits carrying this workflow from creating or editing a GitHub release, whether started from a branch or a tag (do not dispatch against the inherited `v0.1.0` tag, whose older workflow lacks this guard); only pushed `litchat-v*` tags create a draft release, and publishing stays manual.
- Scope workflow tokens to `contents: read` across all workflows and jobs, granting `contents: write` only to the tag-push-only `draft` job that creates the release draft.
- Include `LICENSE` and `THIRD-PARTY-NOTICES.txt` with portable packages, carrying for every linked crate its name, version, relied-on license, repository, copyright notices, full license text, and verbatim `NOTICE` files.
- Require `litchat-xtask` to match the host platform binary name (`litchat.exe` on Windows, `litchat` elsewhere) and refuse symlinks for source and output paths.
- Order `scripts/litchat-relay.service` after user-level `bluetooth.target` without the system-only `network-online.target`.
- Run `scripts/use-rust.ps1` in a child scope so dot-sourcing updates `PATH` without leaking `$ErrorActionPreference` or helper variables, and check the `cargo metadata` exit code in `scripts/build-windows.ps1`.
- Build the Linux archive on `ubuntu-24.04`, so the binary needs glibc 2.39 or later; the release and CI workflows fail if it requires a newer glibc symbol version.

Earlier Witchat release notes are retained in [UPSTREAM-CHANGELOG.md](UPSTREAM-CHANGELOG.md) for historical context, not as LitChat release or test claims.
