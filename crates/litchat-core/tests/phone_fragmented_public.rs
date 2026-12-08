//! Fragmented public text from the official Android app must verify.
//!
//! The phone (bitchat-android v2.2.0) signs the canonical packet over the
//! payload bytes it put on the wire: its encoder compresses with raw DEFLATE
//! (`CompressionUtil.compress`, `Deflater(DEFAULT_COMPRESSION, nowrap)`), and
//! its verifier re-encodes from the bytes it received (`WirePayload`,
//! `BinaryProtocol.decode` feeding `toBinaryDataForSigning`). DEFLATE output
//! is not canonical — encoders differ — so litchat must reuse the received
//! payload bytes for the signature preimage instead of re-applying its own
//! compression policy: re-compressing changes the bytes the signature covers
//! and rejects a valid packet.
//!
//! The long body and independent DEFLATE stream exercise an unpadded
//! signed frame. Splitting must preserve all 64 bytes of its signature.
//!
//! The test models that sender in memory, no radio: sign the canonical frame,
//! fragment the signed frame like `FragmentManager.createFragments`, deliver
//! the fragment packets through `MeshRouter::ingest`, and check the verdict
//! the headless node would report.

use ed25519_dalek::Signer;
use litchat_core::router::{MeshRouter, PublicMessageEvidence};
use litchat_core::MeshEvent;
use litchat_crypto::Identity;
use litchat_protocol::{compression, padding, MessageType, Packet};

/// A public text body that needs several fragments.
const LONG_BODY: &str = "android to linux long 2b7c this sentence carries variation alpha1 bravo2charlie3 delta4 echo5 foxtrot6 golf7 hotel8 india9 juliet10 kilo11lima12 mike13 november14 oscar15 papa16 quebec17 romeo18 sierra19tango20 uniform21 victor22 whiskey23 xray24 yankee25 zulu26 and numbers1234567890 mixed againa1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6q7r8s9t0u1v2w3x4y5z6 with filler thequick brown fox jumps over the lazy dog 0123456789 then repeats zz yy xxww vv uu tt ss rr qq pp oo nn mm ll kk jj ii hh gg ff ee dd cc bb aathen a second sweep aa bb cc dd ee ff gg hh ii jj kk ll mm nn oo pp qqrr ss tt uu vv ww xx yy zz 9876543210 and one more tailp1q2r3s4t5u6v7w8x9y0z1a2b3c4d5e6f7g8h9i0j1k2l3m4n5o6p7q8r9s0t1u2v3w4closing marker 9988 endofbody77";

/// Independent raw DEFLATE fixture: Python zlib, level 1, Z_FIXED, wbits=-15.
/// It deliberately uses a different block strategy from the local encoder.
const LONG_DEFLATE_HEX: &str = concat!(
    "4bcc4b29cacf4c5128c957c8c9cc2bad50c8c9cf4b57304a324f5628c9c82c56284ecd2b49cd4b4e55484e2c2aca4c2d",
    "56284b2cca4c2cc9cccf5348cc29c8483454482a4a2ccb374ace482ccac94c35564849cd29493451484dcec8375548cb",
    "af2829ca2f315348cfcf493357c8c82f49cdb150c8cc4bc94cb454c82a056a28313450c8ceccc93734ccc9cc4d343452",
    "c8cdcc4e353456c8cb2f4bcd4d4a2d323451c82f06da6d68aa509058906868a650589a9a949a6c68ae50949f9b9a6f68",
    "a1509c995a54946868599298979e6f64a0509a9799965f946b64a85096995c925f6464a4500ef44a766aa591b1424551",
    "62a591894265625e766aaa91a94255694ea9919942625e8a425e29c8c262432363135333730b4b03a05b2a52531412d3",
    "1333f3120d938c928d534c524dd3ccd2cd332c322db30cb20d738c728df34cf24d0bcc0acd8b2c8a2d4b0c4a0dcb8cca",
    "8d2b4c2a4dabcc14ca334b3214d2327372528b80a1995a589a999c0d0caffcf23c50c8000320b7a05801e851b0ac424e",
    "6255a5424a7eba8201dc09205d790a45a905a98925c50a55550a95950a1515e5e50a65650aa5a50a25250ac5c50a4545",
    "0a85850a05050af9f90a79790ab9b90a39390ad9d90a59590a99990a19190ae9e90a69690aa9a90a29290ac9c90a4949",
    "0a898960831381d19b9c0ff47a71796a6a015014240754015407540dd403d409d40f34056816d044a0b940d38176006d",
    "02da575808b41ae800a033808e013a09e8b08a0a901b812eb5b430373335313602c62f2870f3f3521572f38b52154a12",
    "33730a0c0b8d8a8c8b4d4a4c4bcdcacccb2d2a2c2b0daa0c138d928c934d524c53cdd2ccd32d322c330db20cb38d728c",
    "734df24cf3cd0acc0b2d8a2c8b0d4a0c4b8dca8ccb4d9273f28b3381493537b1281b1880969616160aa97929f96949f9",
    "2995e6e600",
);

/// A public text body below the compression threshold.
const SHORT_BODY: &str = "b final 3";

const TIMESTAMP_MS: u64 = 1_795_832_362_118;
const FRAGMENT_ID: [u8; 8] = [0x5a; 8];
const FLAG_HAS_SIGNATURE: u8 = 0x02;
const FLAG_IS_COMPRESSED: u8 = 0x04;

/// The unpadded v1 frame used by the phone's fragment writer.
fn phone_frame(
    type_id: u8,
    ttl: u8,
    sender: &[u8; 8],
    mut flags: u8,
    payload_section: &[u8],
    signature: Option<[u8; 64]>,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(1); // version
    out.push(type_id);
    out.push(ttl);
    out.extend_from_slice(&TIMESTAMP_MS.to_be_bytes());
    if signature.is_some() {
        flags |= FLAG_HAS_SIGNATURE;
    }
    out.push(flags);
    out.extend_from_slice(&(payload_section.len() as u16).to_be_bytes());
    out.extend_from_slice(sender);
    out.extend_from_slice(payload_section);
    if let Some(sig) = signature {
        out.extend_from_slice(&sig);
    }
    out
}

/// The packet the phone signs for `text`: compress the payload the way
/// `CompressionUtil` does (raw DEFLATE, declared size prepended), then sign
/// the optionally padded TTL=0 unsigned frame. Return its preimage and the
/// unpadded signed frame from which outgoing fragments are cut.
fn phone_signed_message(signer: &Identity, text: &str) -> (Vec<u8>, Vec<u8>) {
    let payload = text.as_bytes();
    let compressed = compression::should_compress(payload);
    let section = if compressed {
        assert_eq!(text, LONG_BODY, "the compressed fixture belongs to the long probe");
        let deflate = litchat_protocol::hexutil::decode(LONG_DEFLATE_HEX).expect("fixture hex");
        assert_eq!(compression::decompress(&deflate, payload.len()).unwrap(), payload);
        assert_ne!(deflate, compression::compress_raw(payload).expect("local deflate"));
        assert!(deflate.len() < payload.len(), "deflate must shrink the body");
        let mut section = (payload.len() as u16).to_be_bytes().to_vec();
        section.extend_from_slice(&deflate);
        section
    } else {
        payload.to_vec()
    };
    let flags = if compressed { FLAG_IS_COMPRESSED } else { 0 };
    let unsigned = phone_frame(MessageType::Message as u8, 0, &signer.sender_id(), flags, &section, None);
    let preimage = padding::pad(&unsigned, padding::optimal_block_size(unsigned.len()));
    let signature = signer.signing_key().sign(&preimage).to_bytes();
    let wire = phone_frame(MessageType::Message as u8, 7, &signer.sender_id(), flags, &section, Some(signature));
    (preimage, wire)
}

/// `FragmentManager.createFragments` splits the unpadded signed frame and
/// wrap each chunk in a signature-less FRAGMENT packet. Chunks are small
/// enough that each fragment packet's own payload stays under the
/// compression threshold, so the phone's encoder leaves them as they are.
fn phone_fragment_frames(wire: &[u8], sender: &[u8; 8]) -> Vec<Vec<u8>> {
    let chunks: Vec<&[u8]> = wire.chunks(60).collect();
    let total = chunks.len() as u16;
    assert!(total > 1, "the body must actually fragment");
    chunks
        .iter()
        .enumerate()
        .map(|(index, chunk)| {
            let mut section = FRAGMENT_ID.to_vec();
            section.extend_from_slice(&(index as u16).to_be_bytes());
            section.extend_from_slice(&total.to_be_bytes());
            section.push(MessageType::Message as u8);
            section.extend_from_slice(chunk);
            let frame = phone_frame(MessageType::Fragment as u8, 7, sender, 0, &section, None);
            padding::pad(&frame, padding::optimal_block_size(frame.len()))
        })
        .collect()
}

/// A public-only node that has learned `sender` from a verified announce,
/// as the field node had.
fn node_that_knows(sender: &MeshRouter) -> MeshRouter {
    let mut node = MeshRouter::new_public(Identity::generate("headless-node"));
    let announce = sender.build_announce().expect("announce");
    let ingest = node.ingest(&announce.encode(true).expect("announce frame"));
    assert!(
        ingest.events.iter().any(|e| matches!(e, MeshEvent::PeerDiscovered(_, _))),
        "the announce must introduce the sender"
    );
    let peer = node.peers.get(&sender.local_peer_id()).expect("peer learned");
    assert!(peer.verified, "the announce must verify, like the field probe's peer");
    node
}

/// Delivers frames in order and returns the public lines plus the evidence
/// reported for the message.
fn deliver(node: &mut MeshRouter, frames: &[Vec<u8>]) -> (Vec<String>, Option<PublicMessageEvidence>) {
    let mut lines = Vec::new();
    let mut evidence = None;
    for frame in frames {
        let ingest = node.ingest(frame);
        for event in &ingest.events {
            if let MeshEvent::PublicMessage(line) = event {
                lines.push(line.content.clone());
            }
        }
        if ingest.public_message.is_some() {
            evidence = ingest.public_message;
        }
    }
    (lines, evidence)
}

#[test]
fn short_single_frame_phone_message_verifies() {
    let phone = MeshRouter::new(Identity::generate("anon5064"));
    let mut node = node_that_knows(&phone);
    assert!(
        !compression::should_compress(SHORT_BODY.as_bytes()),
        "the probe body is below the compression threshold on every client"
    );
    let (preimage, wire) = phone_signed_message(&phone.identity, SHORT_BODY);
    let wire = padding::pad(&wire, padding::optimal_block_size(wire.len()));
    let decoded = Packet::decode(&wire).expect("single frame decodes");
    assert_eq!(
        decoded.encode_for_signing().expect("canonical").as_slice(),
        preimage.as_slice(),
        "below the threshold both encoders skip compression, so the preimage matches"
    );
    let (lines, evidence) = deliver(&mut node, &[wire]);
    let evidence = evidence.expect("message evidence");
    assert_eq!(lines, vec![SHORT_BODY.to_string()]);
    assert_eq!(evidence.verified, Some(true), "the field probe verified true");
    assert!(!evidence.gossip);
    assert_eq!(evidence.ttl, 7);
}

#[test]
fn fragmented_phone_message_verifies() {
    // A fixed test identity signs this fixture with a final 0x01 byte.
    let seed = format!("08{}", "00".repeat(31));
    let identity =
        Identity::from_stored(&format!(r#"{{"nickname":"phone","noise_secret":"{seed}","signing_secret":"{seed}"}}"#))
            .unwrap();
    let phone = MeshRouter::new(identity);
    let sender = phone.identity.sender_id();
    let mut node = node_that_knows(&phone);
    assert!(
        compression::should_compress(LONG_BODY.as_bytes()),
        "the anomaly body passes the phone's compression check"
    );
    let (preimage, wire) = phone_signed_message(&phone.identity, LONG_BODY);
    assert_eq!(wire.last(), Some(&1), "the signature ends like one byte of padding");
    assert_eq!(padding::pad(&wire, padding::optimal_block_size(wire.len())), wire);
    let decoded = Packet::decode(&wire).expect("signed packet decodes");
    let parts = litchat_protocol::split_packet(&decoded, Some(60)).expect("split signed packet");
    let reassembled: Vec<u8> =
        parts.iter().flat_map(|part| litchat_protocol::Fragment::decode(&part.payload).unwrap().data).collect();
    assert_eq!(reassembled, wire, "the production splitter preserves the signature");
    assert_eq!(
        decoded.encode_for_signing().expect("canonical").as_slice(),
        preimage.as_slice(),
        "the verification preimage must reuse the originator's wire payload bytes, not a re-compression"
    );
    let frames = phone_fragment_frames(&wire, &sender);
    let (lines, evidence) = deliver(&mut node, &frames);
    let evidence = evidence.expect("reassembled message evidence");
    assert_eq!(lines, vec![LONG_BODY.to_string()], "reassembly delivers the full body");
    assert_eq!(evidence.verified, Some(true), "a byte-perfect reassembly must verify");
    assert!(!evidence.gossip);
    assert_eq!(evidence.ttl, 7);
}
