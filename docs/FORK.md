# LitChat identity and compatibility

LitChat is a fork of [Witchat](https://github.com/BarefootJoey/witchat) under the MIT license, with original copyright and Git history retained. It aims to be Bitchat compatible and is designed for headless use with MEDRE.

LitChat's source is on the `develop` branch of the Witchat repository, where LitChat releases are tagged `litchat-v<version>`. The repository itself remains Witchat. Version `0.2.0` is unreleased, and no upstream Witchat release or hardware result qualifies LitChat. See [upstream release history](../UPSTREAM-CHANGELOG.md).

## Application isolation

| Surface | LitChat |
| --- | --- |
| Executable | `litchat` / `litchat.exe` |
| Rust workspace | `litchat-app`, `litchat-protocol`, `litchat-crypto`, `litchat-core`, `litchat-ble`, `litchat-nostr`, `litchat-xtask` |
| Linux data/logs | `$XDG_DATA_HOME/litchat` (default `~/.local/share/litchat`) |
| Windows data | `%APPDATA%\litchat\litchat\data` |
| Windows local data/logs | `%LOCALAPPDATA%\litchat\litchat\data` |
| Downloads | `Downloads/litchat` |
| Linux autostart | `litchat.desktop` |
| Windows startup value | `litchat` |
| Windows notification AppUserModelID | `litchat.desktop` |
| Linux Secret Service | service `litchat`, user `wrap-v1` |
| Windows DPAPI | application entropy `litchat-identity-v1` |
| Relay service | `litchat-relay.service` |

The GUI, relay, and supervised headless profiles use separate identities. LitChat starts fresh with no automatic migration of Witchat keys, contacts, logs, queued messages, or saved files. Do not copy sealed identity files directly; their credential protection namespace is different. Panic wipe and login settings affect only LitChat's own state.

Witchat and LitChat can be installed side by side, but do not run them on the same Bluetooth controller at the same time. Their process locks are per application and per user, not a cross-application radio lease. Stop the other desktop app, relay, and supervised process before starting LitChat, and avoid enabling both startup services. A Bluetooth radio reset affects other users of that controller as well.

## What does not change

- Bitchat BLE service and characteristic UUIDs, testnet UUIDs, packet types, wire encoding, signature and Noise domains, Nostr event formats, QR verification links, and legacy nickname migration.
- Nostr derivation labels `witchat-geo-seed` and `witchat-nostr-identity`, kept unchanged so identical seeds derive identical keys.
- Headless newline-delimited JSON protocol version `1`, capabilities, command and event names, stable message and file keys, admission, handoff, and radio-release semantics. `hello.app_version` reports the package version string.
- MEDRE's `bitchat` adapter ID and schema. It launches the configured `backend_command` (for example `[/opt/litchat/litchat, --headless-mesh]`, adding `--headless-public-files` only when required) without checking the executable name. Existing Witchat adapter qualification applies only at its documented pins; qualify LitChat before replacing them. See [HEADLESS.md](HEADLESS.md).
