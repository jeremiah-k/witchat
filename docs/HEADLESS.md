# Headless public-mesh interface

`litchat --headless-mesh` runs the existing mesh worker with no window and
speaks versioned newline-delimited JSON on stdin/stdout, so another process
can own the node. It is opt-in, local to one machine, and Bluetooth-only:
the mode never constructs the Nostr transport, a Tor proxy, or any other WAN
link — `--relay` is deliberately not reused because its setup loads relay
settings and dials Nostr relays.

The node identity is dedicated: files live in the `headless` profile folder
(under the platform data directory: `$XDG_DATA_HOME/litchat` or `~/.local/share/litchat` on Linux,
roaming application data on Windows; see `hello.identity` for the actual path), never the user's chat
identity. Console logs go to stderr and the rotating file log; **stdout
carries protocol lines only**.

The node claims the same per-user Bluetooth lock as the desktop app,
`--relay`, and `--scan`. Stop other LitChat modes under that account before
starting the node. Stop Witchat on the same controller as well; LitChat uses
a separate lock. If the lock is held or unavailable, the node emits one
startup `error` and exits unsuccessfully before opening Bluetooth.

Protocol version: `1`. Every line — both directions — is one JSON object
with a `"v"` field. Unknown `type` values, missing/wrong `v`, malformed
JSON, invalid UTF-8, and oversized lines get an `error` event; the process never crashes on
bad input.

## Bounds

| Bound | Value | Behavior beyond it |
| --- | --- | --- |
| stdin line | 256 KiB | refused, `error`, then read the next line |
| command backlog | 32 lines | up to 2 s admission wait, then input failure |
| stdout backlog | 128 lines | stop with a failing exit status |
| public text body | 32 KiB | `send_result` state `too_large` |
| public file bytes | 96 KiB | `send_result` state `too_large` |
| sends in flight | 16 | `send_result` state `overflow` |
| shared outbound queue | 128 jobs | `overflow` for sends, counted drop for mesh traffic |
| pending relay copies | 256 | oldest dropped |
| retained sync replies | 512 packets and 4 MiB of retained payload | dropped and counted in `sync_reply_drops` |
| sync reply lifetime | 60 s from arrival | expired reply dropped and counted in `sync_reply_drops` |
| sync reply replay | one tracked replay at a time; retry every 100 ms | a reply refused past its 60 s lifetime is dropped and counted in `sync_reply_drops` |
| recent public message keys | 4096 | oldest evicted |
| shutdown | 3 s shutdown plus 1 s process slack | exit code 3 if exceeded |

Router-level dedup and fragment tables keep their existing caps. Clients must fit the encoded JSON line as well as the decoded body; escaping can exceed the line limit.

## Events (stdout)

- `hello` — first line on successful startup. `protocol`, `app_version`, `node` (`peer_id`, `nickname`),
  `identity` path, `advertise` (advertising confirmed at the time of the event),
  and `public_file_max_bytes` (positive when file mode is enabled, null otherwise).
- `radio_state` — on adapter/role/link change, on demand, and every 30 s.
  `ready` (scan startup confirmed), `reason` (current status or failure detail),
  `advertising`, `advertising_error` (peripheral setup failure or null),
  `links`, `link_ids`, `neighbors` (bound peers plus unbound writable links),
  and `stats`: `frames_in`, `messages_in`, `files_in`, `relay_scheduled`,
  `relay_cancelled`, `dedup_drops`, `channel_lagged`, `sends_admitted`,
  `sends_sent_local`, `sends_partial`, `sends_uncertain`, `sends_no_link`,
  `sends_refused`, `outbound_drops`, `sync_reply_drops`.
  `messages_in` counts `message` events and `files_in` counts `file`
  events, each after deduplication. `sync_reply_drops` counts retained replies dropped at a retention bound,
  expired past their lifetime, or refused by the outbound queue; a full
  queue keeps the reply for the next retry tick.
  A working idle radio and a controller or registration failure differ in
  `ready`/`reason`. `hello` can arrive while peripheral setup is pending. A later
  `radio_state` reports whether advertising started or failed.
  After dropped observations, the node refreshes scan and writable-link data
  and relearns peer bindings from signed announces.
- `message` — one public text received.
- `file` — one verified public file received when file mode is enabled.
- `send_result` — an admitted send emits `queued` followed by a terminal result; an immediate refusal emits only its refusal, see below.
- `goodbye` — last line: `reason` (`eof`, `requested`, `interrupt`, `input_failed`, `output_failed`),
  `radio_released`, `os_held_links`, `os_held_links_known`, `os_unknown_links`. `radio_released: true`
  confirms that LitChat settled its native I/O and released its radio owners.
  On Linux, dropping the BlueR registration handles requests GATT and
  advertisement unregistration. The locked BlueR API does not return the
  daemon's replies, so the flag cannot confirm either unregistration.
  `os_held_links` lists positively observed connections after release;
  `os_held_links_known: false` means the scoped census was incomplete (for
  example, a failed native query or timeout). An empty list alone is not
  evidence of no held connections. `os_unknown_links` lists observed
  addresses the census asked about but could not settle — the query failed
  or never answered them. The census gives each observed address exactly
  one verdict: held (`os_held_links`), confirmed gone, or unknown
  (`os_unknown_links`), so the unknown list is disjoint from the held list,
  and a non-empty `os_unknown_links` keeps `os_held_links_known` false.
  The next run should ask about those addresses again. On Linux the inbound census records addresses observed in
  writes and socket acquisitions. It is incomplete when a notification socket
  can hide subscribers. Outbound addresses are queried through the adapter.
  Coverage is bounded to 64 observed addresses per role. The
  scoped census can be incomplete even when local radio owners have settled.
  A missing `goodbye` means radio release cannot be established. Pending sends get a terminal `uncertain` result
  before `goodbye` if they cannot finish within the drain budget.
- `error` — refused input: `reason`, `request_id` when one was supplied.
  Oversized or invalid UTF-8 lines cannot preserve a request ID and may report null.
  A fatal startup error can instead be the first and only line, followed by
  a failing exit. In that case `request_id` is null.

SIGINT (`Ctrl-C`) takes the `interrupt` path; SIGTERM is not caught and
kills the process — a parent that owns the child should prefer stdin EOF or
the `shutdown` command. The shutdown deadline starts on EOF, a shutdown
command read from stdin, interrupt, or pipe failure. A shutdown command starts
that deadline even if radio registration is still pending. A full command queue
allows at most two seconds for admission. If admission expires, this wait
counts toward the four-second process deadline. Adapter discovery has a
five-second startup allowance, independently of shutdown. Once a stdout
failure is recorded, the node stops admitting public sends. Commands admitted
before that failure is recorded may lack a readable receipt; the parent must
regard their outcome as uncertain. Interrupt and input failure also fence new
send admission; EOF and requested shutdown may drain already admitted
commands. After a shutdown command the parent
can keep stdin open while waiting for the child to exit. Keep draining stdout
through `goodbye`. Wait for `hello` and the radio state before sending work that requires
a live radio. Closing stdin before discovery finishes can cancel discovery; buffered
commands are still classified but may return `no_radio`.

## `message`

```json
{"v":1,"type":"message","key":"bitchat.pub.v1:<sender_hex>:<timestamp_ms>:<sha256-of-body>","peer_id":"<sender_hex>","display_name":"<nick>","timestamp_ms":1700000000000,"text":"hello","provenance":"live","verified":true,"ingress":"in:AA","hops_left":7}
```

- **`key`** is the stable native key: `bitchat.pub.v1:` + sender id hex +
  the packet timestamp + the SHA-256 of the UTF-8 body. It survives relay
  hops (the body, sender and timestamp do not change), reconnects, and
  fragment reassembly (a reassembled message yields the same key as a whole
  copy of the same body). It distinguishes two valid same-sender,
  same-timestamp messages because the body digest differs. It is
  deliberately not a Rust process hash and not the raw packet payload,
  which compression, padding and legacy envelopes vary.
  Newly compressed packets use raw DEFLATE. Re-encoding an unchanged packet
  preserves the sender’s compressed bytes, including legacy zlib encoding.
- **`provenance`** is `gossip` if the packet or any fragment used for
  reassembly carried the replay marker (`is_rsr`). Otherwise it is
  `live`. A mix of live and replayed fragments is treated as gossip.
- **`verified`** is `true` when the signature of this exact public packet,
  including after reassembly, verifies against the sender's verified announce.
  It is `false` when the check ran and failed and `null` when the router has
  no verified peer key.
- `display_name` is the sender's announced nickname, or a short id when
  unknown. `ingress` is the link the completing frame arrived on.

## Sends

BlueZ ingress has two forms. A write that matches a live notification
writer is attributed to that writer as `in:bluez:<acquisition-address>`;
such a socket may serve multiple phones, and a successful local write to
it does not identify an exclusive recipient. A write that arrives without
a matching live writer carries the plain `in:<address>` form — the
acquisition address alone — for that delivery.

### Public files

Start LitChat with both `--headless-mesh` and `--headless-public-files` to
enable the `send_public_file` command and the `file` event. Without
`--headless-public-files`, a `send_public_file` request gets an `error`
naming `--headless-public-files`. Files are broadcast on the public BLE
mesh. The native file packet carries a filename, MIME type, and bytes. Its
bytes use standard padded base64 on stdin/stdout.

```json
{"v":1,"type":"send_public_file","request_id":"file-1","filename":"note.bin","mime_type":"application/octet-stream","data_b64":"aGVsbG8="}
```

The filename may be null. A supplied name is a basename of at most 255 UTF-8
bytes. The MIME type and content must pass the mesh file format's validation.
The 96 KiB payload ceiling leaves room for the signed envelope and metadata.
The encoded file must also fit within the phone's 256-fragment limit.
Packet-only links with smaller capacities, such as 185 bytes per packet, have
a lower usable file size. LitChat excludes links that cannot carry the full
transfer. Independently of capacity, the Android assembler expires a fragment
set 30 seconds after its first fragment. At the fragment write rates observed
on Android phones (about 236-300 ms per write), a ceiling-size transfer of
roughly 210 fragments needs 50-63 seconds, so practical Android transfers
stay well below the ceiling; receipt near the ceiling on stock Android is not
verified. Completed local handoff requires one link to accept every frame.
A send with no eligible writer returns `no_link`.
File sends share the existing result states and use the bulk lane. The
scheduler leaves at least 20 ms after each locally handed-off file fragment
before starting the next fragment of the transfer. Control traffic can use
that interval. Windows central links use acknowledged ATT writes for files
when the remote characteristic supports them. The acknowledgment is for
the individual GATT write. Verify file reassembly and receipt at the
destination.

A received `file` carries `key`, `peer_id`, `display_name`,
`timestamp_ms`, `kind` (`image`, `audio`, or `file`), `filename`, `mime_type`,
`data_b64`, `provenance`, `verified`, `ingress`, and `hops_left`. Verified
broadcast files use `bitchat.file.v1:<sender_hex>:<timestamp_ms>:<digest>`,
where the digest covers the decoded, signed TLV payload. This preserves
identity across hops, fragments, and compression. Repaired files keep gossip
provenance. One local handoff says the complete frame set crossed a local
writer. A recipient observation is a separate test.

### Public text

Request on stdin:

```json
{"v":1,"type":"send_public","request_id":"r-7","text":"hello mesh"}
{"v":1,"type":"radio_state"}
```

Results on stdout correlate by `request_id`. Use a unique ID for each
in-flight request. Reusing an active ID returns an `error` and leaves the
original request active. A send that entered the lane carries its message
`key` through its terminal result.

| State | Meaning |
| --- | --- |
| `queued` | admitted to the outbound lane; nothing proved yet |
| `sent_local` | every frame completed a local write or notify on at least one common link generation; `links` gives the link IDs |
| `partial` | some frames completed or may have been written, with no common link generation confirmed for all of them; `links_per_frame` lists confirmed local handoffs only, and `uncertain` is a send-level flag: true when one or more writes were left in flight, it does not identify which frames |
| `uncertain` | shutdown or writer failure prevented a terminal BLE result |
| `no_link` | no link writer took any frame |
| `no_radio` | no radio attached at all |
| `overflow` | all 16 slots are in use or the outbound queue is full |
| `too_large` | body over 32 KiB of text or 96 KiB of file bytes; not admitted |
| `invalid` | empty body; not admitted |

Every result carries `request_id` and `state`, `key` from `queued` on (null for
the refusals that never built a packet: `invalid`, `too_large`, `overflow`,
`no_radio`), and `frames` with `links`, null until a terminal radio outcome
exists (`sent_local`, `partial`, `no_link`). `frames` is the packet's frame
count; `links` names the link IDs that carried every frame — the whole send's
links on `sent_local`, empty on `partial` and `no_link`. `detail` gives a
human-readable reason on every state except `queued` and `sent_local`;
`partial` alone adds `uncertain` and `links_per_frame` from the state table.

The evidence for `sent_local` comes from native write or notify completion
on the same writer generation for every frame. A reconnect at the same address
has a new generation. On Linux, each BlueZ notification socket reports its
negotiated capacity. BlueZ can share a socket across subscribers and may
expose only the initial subscriber's address. Each notification carries one
complete encoded packet or protocol fragment within that socket's capacity.
A successful write confirms handoff to that socket. A second subscriber can
have a smaller ATT MTU and receive a truncated notification. Verify delivery
at each subscriber behind a shared socket.
Public broadcast has no acknowledgment of message reassembly. An expired
native write deadline retires the central writer with delivery uncertainty.
The operating system may still finish a write after its host future is
dropped. Do not automatically resubmit `partial` or `uncertain` sends.
An incomplete notification
stream is retained only while progressing: 30 s without a write, or ten
minutes since the partial frame's first byte even while writes keep arriving.
A byte stream without an explicit packet boundary cannot reliably distinguish
an abandoned prefix from the payload of a slowly arriving frame. A failed
Windows notification retires its writer generation; transient failures may be
reconciled after backoff, while unreachable sessions remain retired until
the subscription changes.

Wait for the terminal result for `r-7` before asking the node to stop.

```json
{"v":1,"type":"shutdown"}
```

Relaying follows the existing router policy (TTL caps, randomized delay,
duplicate cancellation). Announces go out on start, on link-up, and every
15 s. The router accepts broadcast text, announces, leaves, and eligible
public sync traffic. Private handshakes, directed text, prekey bundles,
and voice are discarded before dispatch. Files are also discarded unless
`--headless-public-files` is enabled; only eligible signed broadcast files
from verified senders are accepted. Received file fragments become eligible
for repair replies only after the reconstructed file passes validation.
Files received before sender verification can be retried. The node asks
live neighbors for missing public fragments and serves successfully handed-off
local messages and eligible file fragments to public sync requesters. Failed and uncertain local sends stay out of the
sync cache, leaving the next send decision with the parent.

## Running it

```bash
litchat --headless-mesh              # advertise + scan (both roles)
litchat --headless-mesh --no-advertise   # central-only
```

`--testnet`, `--low-power` and `--nick` are shared with the other modes.
The single-instance lock uses mode name `headless`.

## Tests

`crates/litchat-app/src/headless_mesh/tests.rs` and its child modules drive
the node with a fake radio. They cover stable keys, packet provenance,
handoff evidence, admission limits, and shutdown. The Unix process test
keeps stdin open well past the shutdown budget, sends a shutdown command,
and checks that the process supervisor exits with the pipe still open.
The process tests also exercise bounded input and blocked stdout.

Peer repair remains best-effort.
