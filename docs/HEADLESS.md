# Headless public-mesh interface

`witchat --headless-mesh` runs the existing mesh worker with no window and
speaks versioned newline-delimited JSON on stdin/stdout, so another process
can own the node. It is opt-in, local to one machine, and Bluetooth-only:
the mode never constructs the Nostr transport, a Tor proxy, or any other WAN
link — `--relay` is deliberately not reused because its setup loads relay
settings and dials Nostr relays.

The node identity is dedicated: files live in the `headless` profile folder
(`~/.local/share/witchat/headless/identity.json`), never the user's chat
identity. Console logs go to stderr and the rotating file log; **stdout
carries protocol lines only**.

Protocol version: `1`. Every line — both directions — is one JSON object
with a `"v"` field. Unknown `type` values, missing/wrong `v`, malformed
JSON, invalid UTF-8, and oversized lines get an `error` event; the process never crashes on
bad input.

## Bounds

| Bound | Value | Behavior beyond it |
| --- | --- | --- |
| stdin line | 64 KiB | refused, `error`, then read the next line |
| command backlog | 32 lines | input backpressure |
| stdout backlog | 128 lines | stop with a failing exit status |
| public text body | 32 KiB | `send_result` state `too_large` |
| sends in flight | 16 | `send_result` state `overflow` |
| pending relay copies | 256 | oldest dropped |
| observed frame identities | 1024 | oldest dropped |
| shutdown | 3 s shutdown plus 1 s process slack | exit code 3 if exceeded |

Router-level dedup and fragment tables keep their existing caps.

## Events (stdout)

- `hello` — first line. `protocol`, `app_version`, `node` (`peer_id`, `nickname`),
  `identity` path, `advertise`.
- `radio_state` — on adapter/role/link change, on demand, and every 30 s.
  `ready` (working radio), `reason` (adapter info or failure detail, null when
  nothing to report), `advertising`,
  `links`, `link_ids`, `neighbors` (distinct peers reachable on live links),
  and `stats`: `frames_in`, `messages_in`, `relay_scheduled`,
  `relay_cancelled`, `dedup_drops`, `channel_lagged`, `sends_admitted`,
  `sends_sent_local`, `sends_partial`, `sends_no_link`, `sends_refused`.
  A working idle radio and a controller or registration failure differ in
  `ready`/`reason`; overflow and refused work are counted, not hidden.
- `message` — one public text received.
- `send_result` — one per send, see below.
- `goodbye` — last line: `reason` (`eof`, `requested`, `interrupt`, `input_failed`, `output_failed`),
  `radio_released`, `os_held_links`.
- `error` — refused input: `reason`, `request_id` when one was supplied.

SIGINT (`Ctrl-C`) takes the `interrupt` path; SIGTERM is not caught and
kills the process — a parent that owns the child should prefer stdin EOF or
the `shutdown` command. The shutdown deadline starts on EOF, a shutdown
command, interrupt, or pipe failure. After a shutdown command the parent
can keep stdin open while waiting for the child to exit. Keep draining stdout
through `goodbye`.

## `message`

```json
{"v":1,"type":"message","key":"bitchat.pub.v1:<sender_hex>:<timestamp_ms>:<sha256-of-body>",
 "peer_id":"<sender_hex>","display_name":"<nick>","timestamp_ms":1700000000000,
 "text":"hello","provenance":"live","verified":true,"ingress":"in:AA","hops_left":7}
```

- **`key`** is the stable native key: `bitchat.pub.v1:` + sender id hex +
  the packet timestamp + the SHA-256 of the UTF-8 body. It survives relay
  hops (the body, sender and timestamp do not change), reconnects, and
  fragment reassembly (a reassembled message yields the same key as a whole
  copy of the same body). It distinguishes two valid same-sender,
  same-timestamp messages because the body digest differs. It is
  deliberately not a Rust process hash and not the raw packet payload,
  which compression, padding and legacy envelopes vary.
- **`provenance`** is `live` when the frames that carried the message were
  not sync replays (`is_rsr`), `gossip` when they were, `unknown` when no
  frame was observed. Caveat: a reassembled message reports the provenance
  of its arriving fragment copies, which cannot distinguish a mix of live
  and replayed fragments; the live case (all fragments arrived live) is
  exact.
- **`verified`** is `true` only when the sender has a verified announce
  (its announced signing key derives to its peer id) **and** this exact
  packet carries a valid signature over itself; `false` when that check
  ran and failed; `null` when no evidence exists (fragmented messages are
  not re-verified, and senders without a verified announce carry no
  evidence either way).
- `display_name` is the sender's announced nickname, or a short id when
  unknown. `ingress` is the link the completing frame arrived on.

## Sends

Request on stdin:

```json
{"v":1,"type":"send_public","request_id":"r-7","text":"hello mesh"}
{"v":1,"type":"radio_state"}
{"v":1,"type":"shutdown"}
```

Results on stdout, each correlated by `request_id` and carrying the message
`key`:

| State | Meaning |
| --- | --- |
| `queued` | admitted to the outbound lane; nothing proved yet |
| `sent_local` | **every frame of the packet was accepted on at least one common link's write boundary**; `links` names the consistent links, `frames` the frame count |
| `partial` | some frames went out on links that did not all carry the rest; delivery uncertain; `links_per_frame` shows each frame's links |
| `no_link` | no live link accepted a frame |
| `no_radio` | no radio attached at all |
| `overflow` | more than 16 sends in flight; not admitted |
| `too_large` | body over 32 KiB; not admitted |
| `invalid` | empty body; not admitted |

The evidence for `sent_local` is the intersection of per-frame accepted
links, not the outbound queue count: the existing `broadcast()` counts
per-frame queue admissions and the app's `send_all` takes the largest of
them, which does not prove one link carried everything. Here the radio
reports the link ids that accepted each frame (`BleCentral::broadcast_links`)
and the loop intersects them. Public broadcast still carries no recipient
acknowledgement: `sent_local` means the local BLE handoff completed, nothing
about what happened beyond the first hop.

Relaying follows the existing router policy (TTL caps, randomized delay,
duplicate cancellation). Announces go out on start, on link-up, and every
15 s. Prekey bundles, private sessions, files, voice and Nostr-backed
features are out of scope for this mode and their commands do not exist.

## Running it

```bash
witchat --headless-mesh              # advertise + scan (both roles)
witchat --headless-mesh --no-advertise   # central-only
```

`--testnet`, `--low-power` and `--nick` are shared with the other modes.
The single-instance lock uses mode name `headless`.

## Tests

`crates/witchat-app/src/headless_mesh.rs` drives the whole loop against a
fake radio (`FrameSink` double): fresh public text once with a stable key,
key stability across hops and reconnects, distinct keys for
same-sender-same-time messages, gossip provenance, fragment reassembly to
one stable key, send admission and local-handoff evidence, honest
no-link/partial/down-radio states, bounded sends with `overflow`, refusal
of oversized/empty/malformed input, and clean shutdown by command, EOF and
interrupt — 16 tests, all in memory.
