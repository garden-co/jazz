//! The append-only branch-view partial-value update command keeps every
//! earlier ordinal and layout, so an older native build only fails to decode
//! the new command (and the host refuses that edit) while every existing
//! command, `UpdateLargeValues` included, decodes as before.
use super::*;

fn view_update_bytes() -> Vec<u8> {
    let mut bytes = vec![47, 4];
    bytes.extend_from_slice(b"docs");
    bytes.extend_from_slice(&[0x11; 16]);
    bytes.extend_from_slice(&[1, 9, 2]);
    bytes.extend_from_slice(b"[]");
    bytes.push(2);
    bytes.extend_from_slice(b"{}");
    bytes
}

/// No actors: pin the new command's bytes, which `crates/jazz-rn`'s
/// `index.test.tsx` encodes from TypeScript too.
#[test]
fn branch_view_large_value_update_command_has_pinned_bytes() {
    let command = ForegroundDbCommandRequest::UpdateLargeValuesWithOptions {
        table: "docs".to_owned(),
        row_id: [0x11; 16],
        patch: vec![9],
        descriptors_json: "[]".to_owned(),
        options_json: "{}".to_owned(),
    };
    assert_eq!(
        postcard::to_allocvec(&command).unwrap(),
        view_update_bytes()
    );
    assert_eq!(
        postcard::from_bytes::<ForegroundDbCommandRequest>(&view_update_bytes()).unwrap(),
        command
    );
}

/// No actors: the root-only command keeps its ordinal and layout, so a new
/// JS bundle's root partial-value updates still work on an older native
/// build, and an older bundle's work on a new one.
#[test]
fn root_large_value_update_command_keeps_its_bytes() {
    let command = ForegroundDbCommandRequest::UpdateLargeValues {
        table: "docs".to_owned(),
        row_id: [0x11; 16],
        patch: vec![9],
        descriptors_json: "[]".to_owned(),
        updated_at_ms: None,
    };
    let mut expected = vec![30, 4];
    expected.extend_from_slice(b"docs");
    expected.extend_from_slice(&[0x11; 16]);
    expected.extend_from_slice(&[1, 9, 2]);
    expected.extend_from_slice(b"[]");
    expected.push(0);
    assert_eq!(postcard::to_allocvec(&command).unwrap(), expected);
}
