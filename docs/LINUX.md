# Linux

LitChat is a fork of Witchat; upstream Witchat releases and test results do not qualify LitChat. See [identity and compatibility](FORK.md).

Same Rust workspace. BlueZ is required for BLE.

The Linux release archive is built on Ubuntu 24.04 and needs glibc 2.39 or later (Ubuntu 24.04, Linux Mint 22, Debian 13). On an older system, build from source as shown below.

```
sudo apt-get update
sudo apt-get install -y build-essential pkg-config libdbus-1-dev libssl-dev python3 curl
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
bash scripts/build-linux.sh
./dist/linux/litchat --scan
```

Add your user to the `bluetooth` group, then log out and back in:

```
sudo usermod -aG bluetooth "$USER"
```

LitChat scans for phones and publishes the Bitchat GATT service through BlueZ (`GattManager1` and `LEAdvertisingManager1`) so phones can connect to the PC. The status line reads `advertising bitchat service via BlueZ…` or `central-only: <reason>` if peripheral setup fails. The debug log records `accepted GATT write` for complete packets and partial writes. Admitted BlueZ notification sockets log `phone subscribed to our GATT server` and appear as `in:bluez:<acquisition-address>` links, distinct from `in:<address>` write ingress. A socket can serve multiple subscribers; relay selection does not exclude the socket solely because its acquisition address matches ingress. Each successful local socket write hands BlueZ one complete packet or fragment within the socket’s capacity. `--no-advertise` turns off the peripheral role.

Packet-oriented notification writers require at least the minimum mesh packet size. Do not split a packet into arbitrary 20-byte notifications: peers that decode each notification independently cannot reconstruct that stream. BlueZ versions differ in socket fanout and can share a socket across subscribers; a successful send describes the socket, not any phone's receipt. Qualify concurrent subscribers and mixed MTUs separately. A daemon that does not support notification acquisition may leave the peripheral receive-only; use the central path in that case.

The separate [BitChat Desktop](https://github.com/youhanasheriff/bitchat-desktop) Linux preview provides GTK4 discovery. LitChat on Linux uses the iced messenger from this repository.

## Run a Linux release

The release tarball contains the executable, its checksum, build provenance,
and license notices. From the directory containing the download, set
`archive` to the filename you downloaded. Extract it into a fresh directory
and check the executable before starting it:

```bash
archive=litchat-0.2.0-linux-x86_64.tar.gz
directory=$(mktemp -d ./litchat.XXXXXX)
tar -xzf "$archive" -C "$directory" &&
  cd "$directory" &&
  sha256sum -c litchat.sha256 &&
  ./litchat
```

## 32-bit ARM boards

The armhf archive targets ARMv7 Linux with a hard-float userspace and glibc
2.39 or newer. Check the board with `dpkg --print-architecture` and
`getconf GNU_LIBC_VERSION`. Use the headless commands on displayless
boards:

```sh
./litchat --help
./litchat --scan
```

The Bluetooth scan requires a working BlueZ service and a supported
controller. The build checks startup under QEMU. Verify scanning and an
exchange with another Bluetooth peer on the board before deploying it as
a relay or a bridge backend.

## Headless relay

`litchat --relay` relays for the mesh with no window, for a box left on. It is its own node: identity, settings and logs live in a `relay` folder under the data dir (`~/.local/share/litchat/relay`), so private messages to your own identity never land on a process nobody reads. While on mains power it holds a logind `idle` inhibitor (`systemd-inhibit --list` shows it); `--allow-sleep` turns that off. Every 15 minutes it logs what it did for the mesh, as counts.

Run it as a user service from the repo (one line each):

1. `mkdir -p ~/.local/bin ~/.config/systemd/user && cp dist/linux/litchat ~/.local/bin/ && cp scripts/litchat-relay.service ~/.config/systemd/user/`
2. `systemctl --user daemon-reload && systemctl --user enable --now litchat-relay && systemctl --user status litchat-relay --no-pager`
3. `sudo loginctl enable-linger "$USER" && loginctl show-user "$USER" -p Linger` (starts at boot without a login)
4. `journalctl --user -u litchat-relay -n 50 --no-pager` (the same lines also go to `~/.local/share/litchat/relay/logs`)

Stop it with `systemctl --user disable --now litchat-relay`. BlueZ runs as a system service. Enable it separately and check the relay logs after starting the user unit. Nostr relay connections retry when network connectivity is available. The relay connects to Nostr relays directly unless its own `relay/social.json` has a `tor_proxy` (copy the field from your main `social.json`). Run the relay or the GUI on one machine, not both: they share the Bluetooth adapter, so whichever starts second exits and names the one already running (the unit retries every 10 s, so the relay resumes once the window app quits).

For the [Linux lab](../CONTRIBUTING.md#linux-lab), check the relay service and inhibitor. For a traffic check, send between two phones that cannot reach each other directly and that are isolated from all other forwarding nodes (or otherwise have no alternative multi-hop path). The receiving phone displaying the message alone does not attribute the hop to this relay: the relay's periodic `relayed:` count in `journalctl --user -u litchat-relay` must rise across the send while the unit and inhibitor are active.

## Headless Bluetooth interface

Use `litchat --headless-mesh` when another application owns the process. The
[headless protocol](HEADLESS.md) describes the command stream, local send
results, and shutdown handshake. A `sent_local` result whose `links` field
contains an `in:bluez:` writer confirms that every frame reached the same local
notification socket. Check the receiving app to establish delivery.

## Tor (opt-in)

Same LitChat setting as Windows ([WINDOWS.md](WINDOWS.md)): settings > **TOR**, then a local SOCKS5 address. LitChat does not bundle Tor.

- **Tor Browser:** download from [https://www.torproject.org/download/](https://www.torproject.org/download/), leave it connected, use `127.0.0.1:9150`.
- **System tor:** `sudo apt-get install tor` (or your distro's package). The daemon usually listens on `127.0.0.1:9050`. Confirm with `systemctl status tor` and a log line `Bootstrapped 100%`.

If the proxy stops answering, relay traffic pauses instead of going direct. Green vs orange in settings, and what traffic this covers: [WINDOWS.md](WINDOWS.md#tor-opt-in).

### Disconnect

Turn **route relays through tor** off in settings to send location channels and Nostr DMs direct again (relays see this PC's IP; presence stops). Quitting Tor without that toggle **pauses** relay traffic instead.

- **Tor Browser:** quit the browser (closes port 9150).
- **System tor:** `sudo systemctl stop tor` (until reboot), or `sudo systemctl disable --now tor` so it stays off.

Closing the window leaves LitChat in the tray when a notification-area host is running (StatusNotifier / KDE / GNOME panel). Notifications for private messages and mentions use `org.freedesktop.Notifications` and never include the message text.

Identity is `identity.json` under the platform data dir. When a session Secret Service (GNOME Keyring, KWallet, KeePassXC, …) is running, the file is an envelope around ciphertext and the wrap key lives in the keyring; the 24 h DM outbox is sealed the same way. Without a keyring the identity is mode `0600` plaintext and the outbox stays in memory. Windows uses DPAPI for both.

CI builds the Linux binary in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml). Release downloads are built by CI from a tagged `litchat-v<version>` commit.

### Notification scope

A notification writer represents a BlueZ socket. BlueZ 5.66 can share one
socket across subscribers and may expose only the acquisition address. A
successful local datagram write describes the socket, not any phone's
receipt. Check the receiving phone to establish delivery. The socket's
frame limit conservatively reflects all known capacity evidence: each
AcquireNotify acquisition and each incoming write contributes its observed
payload limit. A later acquisition may replace the acquiring peer's pre-exchange write limit. Each socket retains its own immutable capacity ceiling. A revision-matched disconnect observation may remove a
contribution; socket closure alone does not prove departure from a shared
connection. While a writer remains live, a timer checks both pinned bounds and nearly full capacity ledgers even when no phone writes. Checks normally share a 30-second interval; a new address facing a full table can request an earlier check, at most once per second. Only revision-matched confirmed departures remove contributions. The bounded ledger retains the minimum of any overflow
observations until the radio owner ends. A capacity below the minimum frame
size prevents transmission; it is never rounded upward. Delivery to subscribers whose
capacity LitChat never observed, and multi-phone delivery with mixed
MTUs, still require native qualification. The peripheral notification
path requires an AcquireNotify socket. A phone that negotiates a capacity
smaller than a complete packet or fragment needs an outbound central
path. The subscription log records link admission, not every acquisition. A socket that cannot carry a minimum mesh frame is not admitted. On BlueZ releases with per-ATT sockets, the scope is still conservatively treated as unknown unless the API proves exclusivity; a smaller observed peer may therefore constrain a dedicated socket. The remote GATT StartNotify operation configures the remote CCC; local BlueZ then uses AcquireNotify when supported. A daemon that falls back to local StartNotify cannot use this socket-only notification method.

During shutdown LitChat joins its notification tasks and drops the
advertisement and GATT handles. The BlueZ library requests unregistration
asynchronously, and LitChat never sees the daemon's reply: a report that
the radio released is a receipt for settled local teardown, not a
daemon-acknowledged unregistration, and a notification supervisor that
fails to join keeps the release unconfirmed. The held-link census is
separate from that release: an advertised run remains incomplete because BlueR may acknowledge a late
acquisition after the notification control receiver closes. A central-only
run can report a complete census if all recorded candidates were queried and
answered. A completed census preserves
the connections it observed. A partial census can remove a saved address only when every relevant queried adapter confirms it disconnected and native cleanup is settled. Unknown addresses remain. A census that had to replace a damaged
connection record stays incomplete until a radio cycle clears the
archived damaged bytes; an expired shutdown deadline retains positive connection observations that
completed before the timeout. An incomplete report writes `ble-held.incomplete`, so the next start can offer a radio reset even
when there is no address to query. This records uncertainty, not a confirmed
held connection; only a successful radio cycle clears the marker.

Incoming write prefixes expire after inactivity or an observed
disconnect. BlueZ does not supply a connection generation with these
callbacks. A same-address reconnect can race disconnect observation, and
an abandoned prefix followed by more bytes is indistinguishable from a
slow transfer. An observed disconnect or 30 seconds without writes clears it,
and a partial frame is abandoned ten minutes after its first byte even while
writes keep arriving, so traffic behind an abandoned prefix cannot keep it
alive indefinitely. Both bounds are evaluated when the next write arrives;
neither evicts an idle prefix on its own — except that `watch_device` runs an
independent timer for the device it watches: if no further write arrives, it
evicts an idle partial stream once 30 seconds pass without one. That idle
eviction is distinct from the ten-minute frame-age check, which only runs
when the assembler receives more bytes.
A header that declares more payload than the decoder could ever accept
resets the stream at once instead of waiting for those recoveries.
While a notification link is live for the write's address, LitChat
attributes those frames to that link (`in:bluez:<acquisition-address>` with
its generation) so the phone's announce binds the link for directed traffic;
without a live link, frames carry the bare `in:<address>` ingress id and
bind nothing. A shared socket does not make that attribution an exclusive
recipient: BlueZ can forward a directed send to every subscriber it
acquired the socket for, and the local write confirms none of them
received it. Check the receiving phone.

A transfer that cannot fit the wire fragment count and payload limits is refused
before native writes rather than attempted as one oversized GATT value. This
can restrict large encrypted desktop files; a larger compatible transfer format
requires separate peer qualification. A timed-out central GATT operation
quarantines its address for the lifetime of the radio owner: a replacement
outbound attach to that address is skipped, while inbound notification
subscriptions for the address are not. When a central link's writer exits on
its own while the phone also holds a live inbound link on the same adapter and device — one
ACL carries both directions — the writer leaves the device connection to that
inbound link instead of calling `Device1.Disconnect`, which would end the
phone's subscription and, for a non-trusted device connected over LE bearer,
disable its incoming connections until `Connect` is called again
(`org.bluez.Device(5)`, method `Disconnect`); the quarantine makes no such
connect, so the writer records its own release as unconfirmed while the link
stays up. A writer exiting during shutdown still disconnects, so the release
evidence at exit is unchanged. A link entry that now belongs to a newer
generation is left to that generation's writer. The quarantine is not lifted
early: no backend in use reports whether a cancelled native operation actually
settled — WinRT cancels a dropped write without acknowledgment and BlueZ may
still be processing a write whose reply LitChat discarded, so a later connect
or disconnect on the same device proves only itself. A radio reset or app
restart starts a fresh radio owner with an empty quarantine. Quarantine
membership is per address: a full address history makes the shutdown census
incomplete but never blocks addresses that produced no unsettled operation.
A BlueZ notification socket send that times out is separate from those GATT
quarantines and keeps the socket for later frames. What the send reports
depends on where it stopped: a socket that never becomes writable before the
frame deadline submits no datagram, keeps the socket, and reports `Refused`
(the retry stays eligible), while a native send failure after submission can
report `Uncertain` because the packet may still have reached the socket.
