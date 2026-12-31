# Headless public-mesh interface

`witchat --headless-mesh` runs a public mesh node with no window and speaks
versioned newline-delimited JSON on stdin/stdout, so another process can own
it. It is local to one machine and Bluetooth-only: the mode never builds the
Nostr transport, a Tor proxy, or any other WAN link. `--relay` is not reused
because it loads relay settings and dials relays.

The node identity is dedicated: files live in the `headless` profile folder
under the platform data directory (`$XDG_DATA_HOME/witchat/headless` when
`XDG_DATA_HOME` is an absolute path, else
`~/.local/share/witchat/headless`, on Linux;
`%APPDATA%\witchat\witchat\data\headless` on Windows; see `hello.identity` for
the actual path), never the user's chat identity. Console logs go to stderr and
the daily rotating file log under `$XDG_DATA_HOME/witchat/headless/logs` (or
`~/.local/share/witchat/headless/logs`) on Linux and
`%LOCALAPPDATA%\witchat\witchat\data\headless\logs` on Windows;
**stdout carries protocol lines only**.

The node claims the shared per-user Bluetooth lock under mode `headless`. Stop
other Witchat modes for that account before starting it. If the lock is held
or unavailable, the node writes one startup `error` line and exits
unsuccessfully before opening Bluetooth.

On Linux the optional passphrase gate runs before the node starts. When a
session Secret Service keyring is available, the gate bypasses the passphrase
and ignores `--passphrase-file` (and `--passphrase`); an identity sealed with a
passphrase cannot be unlocked while that keyring is available. An existing
Secret Service-protected identity needs its keyring unlocked. For a
passphrase-protected or new profile without an available keyring, stdin is the
protocol pipe, so use `--passphrase-file` (or a systemd credential); there is no
terminal prompt fallback in headless mode.

Protocol version: `1`. Every line, in both directions, is one JSON object with a
`"v"` field. Unknown `type`, missing or wrong `v`, malformed JSON, invalid
UTF-8, and oversized lines get an `error` event; the process never crashes on
bad input.

## Bounds

| Bound | Value | Behavior beyond it |
| --- | --- | --- |
| stdin line | 256 KiB | `error`, then the next line is read |
| command backlog | 32 lines | up to 2 s admission wait, then input failure |
| stdout backlog | 128 lines | stop with a failing exit status |
| public text body | 32 KiB | `send_result` state `too_large` |
| public file bytes | 96 KiB | `send_result` state `too_large` |
| sends in flight | 16 | `send_result` state `overflow` |
| shared outbound queue | 128 jobs | `overflow` for sends, counted drop for mesh traffic |
| waiting relays | 512 | relay schedule reset; duplicate cancellation still applies |
| retained sync replies | 512 packets and 4 MiB | dropped and counted in `sync_reply_drops` |
| sync reply lifetime | 60 s | expired reply dropped and counted in `sync_reply_drops` |
| sync reply replay | one tracked replay at a time, 100 ms tick | kept until a slot or its lifetime ends |
| recent inbound keys | 4096 | oldest evicted |
| shutdown | 3 s plus 1 s process slack | exit code 3 if exceeded |

Router fragment and dedup tables keep their existing caps. Clients must fit the
encoded JSON line as well as the decoded body; JSON escaping can exceed the line
limit.

## Events (stdout)

- `hello` — first line after startup. `protocol`, `app_version`, `node`
  (`peer_id`, `nickname`), `identity` path, `advertise` (GATT advertising
  confirmed at the time of the event), and `public_file_max_bytes` (a number
  when `--headless-public-files` is enabled, null otherwise).
- `radio_state` — on adapter/role/link change, on demand, and every 30 s.
  `ready` (scan startup confirmed), `reason` (status or failure detail),
  `advertising`, `advertising_error`, `links`, `link_ids`, `neighbors`, and
  `stats`: `frames_in`, `messages_in`, `files_in`, `relay_scheduled`,
  `relay_cancelled`, `dedup_drops`, `channel_lagged`, `sends_admitted`,
  `sends_sent`, `sends_partial`, `sends_uncertain`, `sends_no_link`,
  `sends_refused`, `outbound_drops`, `sync_reply_drops`.
  `messages_in` and `files_in` count emitted events after deduplication.
  After dropped observations the node refreshes scan and link state and
  relearns peer bindings from signed announces.
- `message` — one public text received.
- `file` — one verified public file received when file mode is enabled.
- `send_result` — `queued` for an admitted send, then one terminal result;
  refusals emit one result, see [Sends](#sends).
- `goodbye` — last line: `reason` (`eof`, `requested`, `interrupt`,
  `input_failed`, `output_failed`), `radio_released`, and `os_held_links`
  (links the OS still reported after release). `radio_released: true` means the
  radio released within the budget. On Linux the BlueR API does not return GATT
  and advertisement unregistration replies, so the flag cannot confirm those.
  Pending sends get `uncertain` before `goodbye` if they cannot finish in the
  drain budget. A missing `goodbye` means release could not be established.
- `error` — refused input: `reason` and `request_id` when one was supplied.
  Oversized or invalid UTF-8 lines cannot preserve a request ID and report
  null. A fatal startup error may be the first and only line followed by a
  failing exit.

SIGINT (`Ctrl-C`) takes the `interrupt` path; SIGTERM is not caught. Prefer
stdin EOF or the `shutdown` command. The shutdown deadline starts on EOF, a
shutdown command, interrupt, or pipe failure. A full command queue allows at
most two seconds for admission. Adapter discovery has a five-second startup
allowance. The key gate, verbose setting, logging and identity setup run inside
the supervised worker, so EOF, a `shutdown` command or SIGINT still ends a
startup that is blocked, for example on an unanswered keyring prompt. Once a
stdout failure is recorded, no more sends are admitted.
Interrupt and input failure also fence new send admission; EOF and requested
shutdown drain already admitted commands. Keep draining stdout through
`goodbye`. Wait for `hello` and radio state before sending work that needs a
live radio.

## `message`

```json
{"v":1,"type":"message","key":"bitchat.pub.v1:<sender_hex>:<timestamp_ms>:<sha256-of-body>","peer_id":"<sender_hex>","display_name":"<nick>","timestamp_ms":1700000000000,"text":"hello","provenance":"live","ingress":"in:AA","hops_left":7}
```

- **`key`** is the stable native key: `bitchat.pub.v1:` + sender id hex + the
  packet timestamp + SHA-256 of the UTF-8 body. It survives relay hops,
  reconnects, and fragment reassembly. It distinguishes two valid same-sender,
  same-timestamp messages with different bodies. It is not a Rust process hash
  and not the raw payload, which compression, padding, envelopes and
  fragmentation vary.
- **`provenance`** is `gossip` if the packet or any fragment used for
  reassembly carried the replay marker (`is_rsr`); otherwise `live`.
- **`verified` is omitted.** Witchat rejects unverified public messages before
  they reach this stream; presence in `message` implies the router verified the
  signature against the sender's announced key.
- `display_name` is the sender's announced nickname, or a short id when
  unknown. `ingress` is the link the completing frame arrived on.

## Sends

### Public text

```json
{"v":1,"type":"send_public","request_id":"r-7","text":"hello mesh"}
{"v":1,"type":"radio_state"}
```

Results correlate by `request_id`. Use a unique ID for each in-flight request.
Reusing an active ID returns an `error` and leaves the original active. The text
is literal, including a leading slash; the node does not interpret commands.

| State | Meaning |
| --- | --- |
| `queued` | admitted to the outbound lane; carry the message `key` |
| `sent` | every frame reached at least one link queue |
| `partial` | some frames reached no link; `frames` and `missed_frames` given |
| `no_link` | no frame reached any link |
| `uncertain` | shutdown or writer interruption prevented a terminal result |
| `no_radio` | no radio attached or the outbound worker stopped |
| `overflow` | 16 sends in flight or the outbound queue is full |
| `too_large` | text over 32 KiB or file over 96 KiB; not admitted |
| `invalid` | empty text or invalid file contents; not admitted |

Malformed `send_public` commands (missing or non-string `request_id` or `text`)
or a `send_public_file` without a string `request_id` produce an `error` event,
not a `send_result`; other invalid file fields use `invalid`. Refusals that
build no packet use the states above. Every result carries `request_id`, `state`, `key` (from `queued` on; null for
refusals that never built a packet), `frames`, and `missed_frames` (both null
until a terminal outcome exists). `detail` is present on every state except
`sent`, which omits `detail`; `queued` carries `"detail": null`. Only a
`sent` send is remembered for public sync; failed or uncertain sends stay out of
the sync cache, leaving the next decision to the caller. Public broadcast has no
reassembly acknowledgment. Do not automatically resubmit `partial` or
`uncertain`.

`sent` means the outbound worker saw every frame accepted by at least one link
queue. Witchat v0.2.0 does not expose per-link writer generations or native
write-completion receipts, so this result does not prove a single link completed
all frames and does not name links.

### Public files

Start with both `--headless-mesh` and `--headless-public-files` to enable
`send_public_file` and the `file` event. Files are broadcast on the public BLE
mesh. Bytes use standard padded base64.

```json
{"v":1,"type":"send_public_file","request_id":"file-1","filename":"note.bin","mime_type":"application/octet-stream","data_b64":"aGVsbG8="}
```

The filename may be null or omitted. A supplied name is a basename of at most
255 UTF-8 bytes with no path separators or control characters. The MIME type
must be at most 127 bytes and the content must pass the mesh file format's
validation. The 96 KiB payload ceiling is a headless API limit that leaves room
for the signed envelope, metadata, and the 256 KiB JSON line. The protocol
allows larger public files (up to 1 MiB); raise this ceiling only with the line
bound in mind. File sends use the same result states and the bulk lane. A
receiver reports `file` only after the sender signature and file payload are
accepted; files received before a sender announce can be retried.

A received `file` carries `key`, `peer_id`, `display_name`, `timestamp_ms`,
`kind` (`image`, `audio`, or `file`), `filename`, `mime_type`, `data_b64`,
`provenance`, `ingress`, and `hops_left`. Verified broadcast files use
`bitchat.file.v1:<sender_hex>:<timestamp_ms>:<digest>`, where the digest covers
the decoded signed TLV payload. Repaired files keep gossip provenance.

### Scope and relay

The public-only router accepts broadcast text, announces, leaves, public sync
traffic, eligible fragments, and, only with `--headless-public-files`, signed
broadcast files within the frame ceiling. Private handshakes, directed text,
voice, prekey bundles, courier envelopes, board posts, group messages, Nostr
carriers, pings, pongs, and `AnnounceV2` are discarded before dispatch. Public
sync requests and answers are limited to the public message, announce, and
fragment bits; with `--headless-public-files` a file is repaired for sync as
fragment pieces (a file small enough for one frame is sent whole and retained
as a single piece), and leave, board, group, prekey, and file-transfer sync
bits are refused or ignored.
Announces in this mode advertise no private capabilities and trigger no prekey,
vouch, group, board, or courier work.

Relaying follows the existing router policy (TTL caps, randomized delay,
duplicate cancellation). Announces go out on start, on link-up, and every 15 s.
The node asks live neighbors for missing public fragments and serves
successfully handed-off local messages and eligible fragments to public sync
requesters.

```json
{"v":1,"type":"shutdown"}
```

## Running it

```bash
witchat --headless-mesh                     # advertise + scan (both roles)
witchat --headless-mesh --no-advertise      # central-only
witchat --headless-mesh --headless-public-files
```

`--testnet`, `--low-power`, `--nick`, and the Linux `--passphrase-file` flag are
shared with other modes. `--headless-mesh` conflicts with `--relay`, `--scan`,
`--geohash`, `--geo-lab`, `--qr-lab`, `--diag`, `--ble-links`, `--background`,
`--gateway`, `--allow-sleep`, and the terminal `--passphrase` prompt.

## Tests

`crates/witchat-app/src/headless_mesh/tests.rs` and its child modules drive the
node with a fake radio. `crates/witchat-core/src/public_mesh_tests.rs` covers
the public-only allowlist and evidence. Together they cover stable keys,
provenance, admission limits, file opt-in, and shutdown. Keep them on `cargo
test --workspace` but separate from live Bluetooth or recipient evidence.
