//! Byte fixtures shared by the blob stores' v1 layout tests: one node of the
//! v1 large-value codec (the golden in `jazz_types::large_values`), stored
//! for the app a sample Rivet actor maps to, under its default prefix.

use jazz::chunk_store::NodeKey;

/// The app ID of the sample Rivet actor `kzbh4tqv7w2n8x5m3p1c6r9d0f2g4j`
/// (pinned in `jazz-rivet`), which owns the prefix.
pub(crate) const OWNER: &str = "ad25ffe9-9a22-5483-bda0-d2d70fe299cb";
/// The default prefix for that app: `jazz/<app id>/`.
pub(crate) const PREFIX: &str = "jazz/ad25ffe9-9a22-5483-bda0-d2d70fe299cb/";
/// The node's object name: its SHA-256 in lowercase hex.
pub(crate) const NODE_NAME: &str =
    "16e2c8a19cfd936bb443835d260fcb915819d837f46f2c34e558c970cce16073";
/// The v1 leaf node holding the bytes `v1-fixture`.
pub(crate) const NODE_BYTES: [u8; 13] = *b"\x00\x01\x00v1-fixture";

/// The fixture node's key and bytes.
pub(crate) fn node() -> (NodeKey, Vec<u8>) {
    let mut hash = [0u8; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&NODE_NAME[2 * i..2 * i + 2], 16).unwrap();
    }
    (NodeKey { hash }, NODE_BYTES.to_vec())
}

#[test]
fn the_fixture_node_is_the_v1_codec_golden() {
    use sha2::{Digest, Sha256};
    let (key, bytes) = node();
    assert_eq!(
        bytes.iter().map(|b| format!("{b:02x}")).collect::<String>(),
        "00010076312d66697874757265"
    );
    assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), key.hash);
    assert_eq!(key.object_name(), NODE_NAME);
}
