<p align="center"><img src="assets/litchat-256.png" width="112" alt="LitChat logo"></p>

<h1 align="center">LitChat</h1>

LitChat is a fork of [Witchat](https://github.com/BarefootJoey/witchat). It aims to be [Bitchat](https://github.com/permissionlesstech/bitchat) compatible and is designed for headless use with MEDRE.

It runs on Windows and Linux as a desktop client, a headless relay (`litchat --relay`), or a supervised headless Bluetooth mesh node (`litchat --headless-mesh`) for MEDRE. Over Bluetooth LE it joins the nearby Bitchat mesh alongside the official iOS, macOS, and [Android](https://github.com/permissionlesstech/bitchat-android) apps, with Nostr relay fallback for mutual favorites and location channels.

Operational notes before running LitChat:

- LitChat uses separate data, log, startup, and credential namespaces from Witchat, with no automatic migration.
- Do not run Witchat and LitChat on the same Bluetooth controller at the same time.
- No upstream Witchat release or hardware test result qualifies LitChat.

## Highlights

- **Mesh peer:** Bluetooth LE central, plus the peripheral role (Windows, and Linux through BlueZ) when the adapter supports it. Public `#mesh`, relaying, fragments, gossip sync.
- **Headless mesh for MEDRE:** `litchat --headless-mesh` exposes a local Bluetooth-only NDJSON interface on stdin and stdout ([docs/HEADLESS.md](docs/HEADLESS.md)).
- **Private messages:** Noise XX end to end, delivered and read receipts. Undelivered messages wait in an encrypted outbox for up to 24 h and are resent when the person is back; nearby trusted peers can carry a sealed copy to them, and LitChat carries theirs.
- **Favorites over the internet:** mutual favorites keep chatting over Nostr, gift-wrapped like iOS.
- **Location channels:** block-to-region geohash channels, people lists, teleport, and private messages to people there.
- **Files and voice:** photos, voice notes and PDFs, encrypted in private chats. Nothing auto-plays.
- **Opt-in Tor** for every relay connection, fail-closed.
- **Desktop features:** keeps running in the tray, notifications that never show message text, slash commands with completion.
- **Safety:** QR and fingerprint verification, `/block`, triple-click panic wipe.
- **Portable package:** no installer. Your identity stays in your user account, so replacing the folder keeps your keys.
- **Build verification:** SHA-256 checksums, a provenance JSON, MIT license and third-party notices beside the program.
- **First start on Windows:** the browser and SmartScreen report an unknown publisher for unsigned builds. Check the hash before continuing, and do not turn Defender off.

## Download

LitChat's source is on the `develop` branch of the Witchat repository, where LitChat releases are tagged `litchat-v<version>` (titled `LitChat <version>`); the repository itself remains Witchat. Get `litchat-<version>-windows-x86_64.zip` or `litchat-<version>-linux-x86_64.tar.gz` from [LitChat releases](https://github.com/jeremiah-k/witchat/releases). The Linux archive needs glibc 2.39 or later; [docs/LINUX.md](docs/LINUX.md) shows how to build on an older system. Extract the archive into a dedicated directory. The portable package has no setup program: nothing is written to Program Files, and there is no uninstall entry. Put the folder in Downloads, on the desktop, or on a USB stick. Delete the folder when you want the program gone.

Your keys, favorites, and settings stay with your user account, so a newer zip does not reset them and a copy of the folder does not carry them to another computer. On Windows that is `%APPDATA%\litchat\litchat\data`. On Linux it is `$XDG_DATA_HOME/litchat` (normally `~/.local/share/litchat`). Windows logs use `%LOCALAPPDATA%\litchat\litchat\data\logs`; Linux logs sit beside the data. LitChat starts with a new identity and does not import or erase Witchat data. Stop Witchat before using LitChat on the same Bluetooth controller. **Panic wipe** clears it. **Start at login** is off until you turn it on; that setting is what adds a startup entry. More on the keys: [Honest limits](#honest-limits).

The Windows exe is unsigned. Each archive carries a `.sha256`, a provenance `.json` (git commit, compiler, build time), `LICENSE` and `THIRD-PARTY-NOTICES.txt`. What changed and what is known not to work yet: [CHANGELOG.md](CHANGELOG.md).

### First run: the warnings

Windows will warn you before LitChat opens. This build has no publisher signature, so the browser, SmartScreen, and sometimes Defender all say the file is unknown. Those warnings are expected. They are not a report that this file is a known virus. Do not turn Defender off, and do not turn off ransomware protection.

Trust the file when its hash matches this Release, and only then. A match means you have the file the project published. It does not mean Microsoft has reviewed LitChat. If the hash differs, delete the download and get it again from the Release page. Do not run a copy that arrived by mail or from another site. Copying the folder to a USB stick can hide the SmartScreen window and still proves nothing; check the hash anyway.

1. The browser may say the zip is uncommon or block it. Keep it only when the download came from this project's Release.
2. Check the zip before you unzip it. In PowerShell, `Get-FileHash .\litchat-<version>-windows-x86_64.zip` matches the Windows line in `SHA256SUMS.txt` on that Release page. Capital letters do not matter.
3. Unzip. In that folder, `Get-FileHash .\litchat.exe` must match `litchat.exe.sha256` sitting next to the program. That file is the hash of the exe. `SHA256SUMS.txt` is the hash of the zip, so the two numbers are different on purpose.
4. In File Explorer, double-click `litchat.exe`. A window may say the publisher could not be verified. After the hash matched, choose **Run**.
5. A blue window titled "Windows protected your PC" is SmartScreen. The publisher line says unknown. Click **More info**, confirm the name is `litchat.exe`, then **Run anyway**. Windows remembers that file, so the next start is quiet.
6. A toast that says "Risky action blocked", or a window that says "Access is denied", usually means the folder is on the Desktop or inside OneDrive. Defender's ransomware rule is blocking an unsigned program from writing there. Open **Windows Security → Protection history**, select that event, and choose **Allow on device**. Then start `litchat.exe` again from File Explorer. If it still will not start, the remaining clicks are in [docs/WINDOWS.md](docs/WINDOWS.md#defender-risky-action-blocked--access-is-denied).

- **Linux:** needs BlueZ. There is no publisher dialog. Follow the [Linux extraction and checksum commands](docs/LINUX.md#run-a-linux-release), then run `./litchat` from the extraction directory.

For building portable packages and qualifying a release, see [Packaging](docs/PACKAGING.md). The [identity and compatibility notes](docs/FORK.md) list the isolated paths and unchanged interfaces.

## Quick start

1. Open official Bitchat on a phone near the PC, Bluetooth on. Keep it open on the screen until the PC finds it: a PC cannot discover an iPhone while Bitchat is in the background.
2. Start LitChat with Bluetooth on. The phone shows up in the sidebar within seconds; type in `#mesh`.
3. Click a person to message them privately. Star them, and have them star you, to keep chatting over Nostr when you are apart.

Bluetooth off (`HRESULT 0x800710DF`) and other radio trouble: [docs/WINDOWS.md](docs/WINDOWS.md) or [docs/LINUX.md](docs/LINUX.md). Logs rotate under `%LOCALAPPDATA%\litchat\litchat\data\logs` (Windows) or `~/.local/share/litchat/logs` (Linux). Filing a bug? Attach the report from **LitChat/ → debug → copy diagnostics report** (or `litchat --diag`); it leaves out messages, keys and names.

## Compatibility

LitChat follows the official Bitchat wire format rather than extending it:

- Bitchat BLE service and characteristic UUIDs, testnet UUIDs, packet types, wire encoding, Noise and signature domains, Nostr event formats, and QR verification links stay unchanged.
- Internal Nostr derivation labels (`witchat-geo-seed` and `witchat-nostr-identity`) stay unchanged so identical seeds derive identical keys.
- The headless newline-delimited JSON interface (`litchat --headless-mesh`, protocol version `1`) keeps its commands, events, stable message and file keys, and radio-release semantics ([docs/HEADLESS.md](docs/HEADLESS.md)).
- MEDRE's `bitchat` adapter launches the configured `backend_command` (for example `[/opt/litchat/litchat, --headless-mesh]`) without checking the executable name. Existing Witchat adapter qualification applies only at its documented pins; LitChat requires separate qualification before replacing them.

Full isolation paths and compatibility details: [docs/FORK.md](docs/FORK.md).

## Features

<details>
<summary>📡 <b>Mesh</b>: packets, relaying, sync, diagnostics</summary>

- Binary packet encode/decode (v1/v2), padding, zlib/deflate, announce TLVs, public messages.
- BLE central: scan the official service UUID, connect, exchange frames. When the adapter supports the peripheral role, LitChat also advertises the Bitchat service so phones can connect in (WinRT on Windows, BlueZ on Linux).
- Public chat, TTL relay, fragment split/reassembly sized to each link's MTU, packet dedup, and iOS-compatible gossip sync (Golomb-coded set filters) so neighbors fill each other's `#mesh` and peer list without resending what the other already has.
- Reconnects: LitChat announces as soon as a link comes up, so a phone walking back into range sees it within seconds.
- `/ping nick` measures the round trip to a mesh peer (`pong from bob: 42 ms · 3 hops`). `/trace nick` estimates the path from the neighbor lists phones put in their announces (`estimated path: you → amy → bob (2 hops)`). Both work as on iOS.
- **LitChat/ → debug**, after Android's debug sheet: a live mesh map, Bluetooth links with RSSI and traffic (disconnect any), nearby devices (skip a reconnect backoff), peers with session state and capabilities, packet counters with drop reasons, gossip sync, Nostr relay health, and a verbose-logging switch.
</details>

<details>
<summary>🔒 <b>Private messages</b>: Noise, receipts, outbox, favorites, verification</summary>

- Noise XX: pick a person and type. LitChat handshakes automatically, queues the message until the session is secured, resends until the phone acknowledges it, and shows delivered (✓) and read (✓✓) receipts. Transport uses the official explicit-nonce framing. Messages over the official 255-byte limit go out as several, split on word boundaries.
- **Outbox:** a message that is not acknowledged is kept for up to 24 h (100 per person, 8 delivery rounds, as iOS) and sent again, under the same id, whenever that person's phone is back in range. The line says "queued" until then, or "with couriers" once a nearby peer is carrying a sealed copy. The outbox survives restarts, sealed with DPAPI (Windows) or a Secret Service key (Linux); with no keyring it lasts until you quit. A message sent to an out-of-range favorite over Nostr is kept the same way until they acknowledge it. Receivers drop duplicates by message id, and LitChat remembers received ids for 25 h so a resend after a restart is not shown twice.
- **Couriers**, as on iOS: while a mesh message waits, or after every Nostr relay has refused one, LitChat seals a copy to the person's key (a one-time prekey from their published bundle when it has one, so a later key leak cannot open it) and hands it to up to three nearby mutual favorites or verified peers, who deliver it if they meet that person first. A relay that already accepted the message does not get a courier copy. LitChat carries mail the same way for others (opaque, 24 h, at most 40 envelopes) and opens mail carried to you. Couriers never see who wrote it or what it says. Details and limits: [SECURITY.md](SECURITY.md).
- Favorites and verification: star someone (sends the official `[FAVORITED]` notice; a moon means they favorited you first), compare fingerprints, mark them verified. After each handshake both sides exchange signed-key state, and LitChat warns if it contradicts the announce.
- QR verification, compatible with iOS: settings shows a signed "scan to verify me" code that renews every 4 minutes. To verify a phone, hold its QR up to the webcam, open a screenshot of it, or paste the `bitchat://verify?…` link. LitChat marks it verified only when the phone proves it holds the key in the code. `litchat.exe --qr-lab mine` runs the swapped-key experiment.
- Over Nostr: mutual favorites exchange their `npub`. When that person is out of Bluetooth range, LitChat sends an iOS-compatible gift wrap (kinds 1059/13/14, XChaCha20-Poly1305) through the iOS relays, with receipts. Offline favorites stay in the sidebar.
- Private message history is never written to disk (only the encrypted outbox of unsent messages is).
</details>

<details>
<summary>📍 <b>Location channels</b>: geohash cells, people, location DMs</summary>

- **#location channels…** opens the iOS-style list: after you click **get location and my geohashes** once, it shows your block, neighborhood, city, province and region cells with `[N people]`. The position (Windows location, or GeoClue on Linux) is used only as geohashes, kept in memory, never stored; once you have allowed it, LitChat takes a fresh fix at each launch so phones keep counting you. **remove location access** turns it off.
- With a channel open, **HERE IN #cell** lists who was heard in the last 5 minutes. Click a name to message them privately; the message is gift-wrapped between your key for that cell and theirs, so it is not linked to your mesh identity. A phone round trip for these messages is not in the lab log yet.
- **quick join** suggests your region's channel, bookmarks (⚐/⚑) are kept, **teleport** joins any geohash (`/geo 9q8yy` works too). Posts to a cell you are not in carry the `teleport` tag, as on iOS.
- Each channel uses the 5 relays closest to the cell from the same directory iOS uses, refreshed daily from Bitchat's GitHub list and validated by the iOS rules.
- With **route relays through tor** on, relay traffic goes through a Tor already running on this PC, and LitChat sends presence like the phones. Otherwise relays see your IP address, and the sheet says so.
</details>

<details>
<summary>📎 <b>Files, voice, payments</b></summary>

- Incoming images, voice notes and PDFs (signed broadcast, or encrypted in a private chat) are validated (MIME allow-list, magic bytes, 1 MiB cap), saved to `Downloads\litchat` and shown inline. Voice notes play inside LitChat. **Nothing auto-plays.**
- The 🎤 button records a voice note (up to 30 s, Windows). Send files with **+**, drag-and-drop, or `/send <path>`. LitChat advertises the iOS private-media capabilities, so phones send encrypted, and missed private files are resent when the phone reconnects.
- Live push-to-talk from a phone shows "talking live"; the finished note arrives as usual.
- `/pay <cashu-token>` sends a Cashu token as iOS does (public chats need `/pay <token> public`). Cashu tokens and Lightning invoices become chips that open your wallet. LitChat is a carrier, not a wallet.
</details>

<details>
<summary>🖥️ <b>Desktop app</b>: tray, notifications, UI, safety</summary>

- **Keeps running in the tray:** closing the window leaves LitChat relaying and receiving; the tray icon reopens it or quits. Settings > NOTIFICATIONS turns this off. Linux needs a notification-area host (GNOME/KDE panel). **Stay awake while relaying** (off by default) holds off idle sleep on mains power.
- **Headless relay:** `litchat --relay` runs a separate relay node with no window, for a PC or Linux box left on ([Linux](docs/LINUX.md#headless-relay), [Windows](docs/WINDOWS.md#headless-relay)). **LitChat/ → debug → what this PC does for the mesh** shows what any instance relays, as counts only.
- **Headless Bluetooth interface:** `litchat --headless-mesh` runs a local public-mesh node with its own identity. An application can send commands and read observations over stdin and stdout. See the [headless protocol](docs/HEADLESS.md).
- **Notifications:** a toast for private messages and @mentions while LitChat is in the background; clicking it opens the chat. Toasts name who wrote and where, never the message, because they can show on the lock screen. The panic wipe clears them from the notification history.
- Bitchat-style UI: `LitChat/ @nick` header with inline nickname editor, IRC-style `<@nick> text [HH:MM:SS]` rows with per-peer colors, unread envelope, taskbar flash, "seen recently" peers, `#geohash` tags and links you can click.
- `/` shows matching commands; Up/Down picks, Tab or Enter completes. Settings and info open from the `LitChat/` title.
- Safety: `/block` hides a person and keeps their files off disk. `/clear` empties a chat. Triple-click the title (or **panic wipe** in settings) to wipe identity, favorites, bookmarks, history, the outbox, mail you are carrying, and the list of peers this PC has met, after one confirmation.
- Optional saved history: `/history on` keeps `#mesh` and location lines as plaintext JSON (newest 2,000 per channel). Off by default; `/history off` and the panic wipe delete it.
</details>

## Honest limits

- **Bluetooth roles and coverage.** LitChat connects out to phones and can accept incoming connections when the controller supports advertising. Before the rename, Linux BlueZ notifications were checked with stock Android on a peripheral-only link, and two-phone relay through a Windows PC was observed with an iPhone and iPad. The LitChat build and Android two-phone relay still need hardware qualification. Phones that only use Wi-Fi Aware are discoverable once they advertise Bluetooth.
- **Needs a phone.** The mesh cannot be proven without official Bitchat nearby. BitChat Desktop's Windows/Linux previews do not speak GATT, so they are not test peers.
- **Runs while open.** Closing the window leaves LitChat in the tray (Windows, and Linux when the desktop has a notification area). Settings > **start at login** (off by default) starts it hidden in the tray. Quit from the tray icon.
- **Not a wallet.** `/pay` and payment chips are a carrier, like official Bitchat.
- **Tor is opt-in and not bundled.** Settings > TOR routes relays through Tor Browser (`127.0.0.1:9150`) or the tor service (`127.0.0.1:9050`). Without it, location channels and Nostr messages reach relays from this PC's IP ([Windows](docs/WINDOWS.md#tor-opt-in), [Linux](docs/LINUX.md#tor-opt-in)).
- **Keys on disk.** On Windows, identity, the outbox, and the public keys of peers this PC has met are encrypted with DPAPI for your account. On Linux they are wrapped with a session keyring (Secret Service) key when one is available; otherwise the identity is an owner-only file and the outbox and peer list stay in memory. Details: [SECURITY.md](SECURITY.md).
- **iced GUI, not Win32/GTK,** and **not a Mac client** (official Bitchat covers macOS).
- **Do not install official Android from this repo.** Use Play Store or their reproducible releases.

## Build

Requires Rust 1.90+ and, on Windows, [MSVC Build Tools](https://visualstudio.microsoft.com/visual-cpp-build-tools/) (Desktop development with C++).

```
cargo test --locked --workspace
cargo build --locked -p litchat-app --release
```

Release binary: `target/release/litchat.exe` (Windows) or `target/release/litchat` (Linux). Packaging writes the same unzip-and-run folder as the Releases page: `powershell -File scripts/build-windows.ps1` or `bash scripts/build-linux.sh`. If PowerShell says `cargo` is not recognized, run `. .\scripts\use-rust.ps1` first.

Command-line flags:

```
cargo run --locked -p litchat-app -- --headless-mesh  # supervised Bluetooth-only NDJSON node for MEDRE (docs/HEADLESS.md)
cargo run --locked -p litchat-app -- --scan            # terminal mesh client instead of the GUI
cargo run --locked -p litchat-app -- --relay           # headless relay node, own identity (docs/LINUX.md, docs/WINDOWS.md)
cargo run --locked -p litchat-app -- --testnet         # official Debug phone builds (UUID …4B5A)
cargo run --locked -p litchat-app -- --no-advertise    # connect out to phones only; do not publish the GATT service
cargo run --locked -p litchat-app -- --geohash 9q8yy   # terminal location-channel client
cargo run --locked -p litchat-app -- --geo-lab dn      # why a phone does or doesn't list LitChat in a cell
cargo run --locked -p litchat-app -- --qr-lab mine     # swapped-key QR experiments
```

## Commands

| Input | Effect |
|---|---|
| text | send to the open conversation (`#mesh`, a private chat, or a location channel) |
| `/msg nick text` | private message from anywhere (handshakes automatically) |
| `/nick name` | change nickname and re-announce (default `anon` + 4 digits, as on the phones) |
| `/fav nick` / `/unfav nick` | favorite or unfavorite someone and tell them |
| `/hug nick` / `/slap nick` | iOS emotes |
| `/ping nick` / `/trace nick` | round-trip time / estimated mesh path to a mesh peer (`#mesh` and mesh private chats) |
| `/geo <cell>` / `/leave` | join a location channel / leave the open one |
| `/send <path>` | send an image, voice note or PDF (max 1 MiB) |
| `/sendvisible <path>` | private chat with a peer lacking encrypted media: send signed but readable |
| `/pay <token>` | send a Cashu token (`/pay <token> public` in public chats) |
| `/block [nick]` / `/unblock [nick]` | hide or unhide someone |
| `/clear` | empty the open conversation |
| `/history [on\|off]` | saved `#mesh`/location history (off by default) |
| `/who` | re-announce |
| `/help` | list commands |
| `/hs nick` | force a fresh Noise handshake (troubleshooting) |

## Security and contributing

How LitChat protects you, what it does not protect, what it keeps on disk, and how to report a vulnerability: [SECURITY.md](SECURITY.md). Building, checks, project rules and phone test cases: [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, with original Witchat copyright retained in [LICENSE](LICENSE). The protocol is reimplemented from the official iOS/macOS sources, which are released under the **Unlicense**. Official Android is **GPL-3.0**; it was used only as a read-only reference and never copied.
