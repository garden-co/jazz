//! jazz-ffi v2: streaming uploads of large values.

mod common;

use base64::Engine as _;
use common::*;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use jazz_ffi::{JazzHandle, StateListener};
use serde_json::json;

/// A bytes value uploaded in pieces becomes one row's value; an update
/// upload replaces it; an aborted upload writes nothing.
#[test]
fn uploads_stream_a_value_in_pieces() {
    let jazz = JazzHandle::open(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let row = json!({ "label": "big", "count": 1, "flag": true, "tags": [] }).to_string();
    let upload = jazz
        .clone()
        .begin_upload(
            "things".into(),
            "blob".into(),
            "insert".into(),
            None,
            Some(row),
        )
        .unwrap();
    let bytes: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    for piece in bytes.chunks(64 * 1024) {
        upload.push(piece.to_vec()).unwrap();
    }
    let stored = parse(&upload.finish().unwrap());
    let base64 = base64::engine::general_purpose::STANDARD;
    assert_eq!(
        base64.decode(stored["blob"].as_str().unwrap()).unwrap(),
        bytes
    );
    assert_eq!(stored["label"], "big");
    let id = stored["id"].as_str().unwrap().to_owned();
    // A local app holds all of its own value.
    let held = parse(
        &jazz
            .download_progress("things".into(), id.clone(), "blob".into())
            .unwrap(),
    );
    assert_eq!(
        held,
        json!({ "totalBytes": bytes.len(), "doneBytes": bytes.len(), "state": "done" })
    );
    // Without a server nothing uploads.
    assert_eq!(parse(&jazz.transfers().unwrap()), json!([]));
    // A watched download is listed until unwatched.
    let watch = jazz
        .watch_download("things".into(), id.clone(), "blob".into())
        .unwrap()
        .expect("a chunked value");
    assert_eq!(
        parse(&jazz.transfers().unwrap()),
        json!([{ "direction": "download", "table": "things", "id": id, "column": "blob",
            "totalBytes": bytes.len(), "doneBytes": bytes.len(), "state": "done" }])
    );
    jazz.unwatch_download(watch);
    assert_eq!(parse(&jazz.transfers().unwrap()), json!([]));

    let update = jazz
        .clone()
        .begin_upload(
            "things".into(),
            "blob".into(),
            "update".into(),
            Some(id.clone()),
            None,
        )
        .unwrap();
    update.push(b"small".to_vec()).unwrap();
    update.finish().unwrap();
    let read = parse(
        &jazz
            .one(json!({ "table": "things" }).to_string())
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        base64.decode(read["blob"].as_str().unwrap()).unwrap(),
        b"small"
    );

    let aborted = jazz
        .clone()
        .begin_upload(
            "things".into(),
            "blob".into(),
            "insert".into(),
            None,
            Some(json!({ "label": "never", "count": 2, "flag": false, "tags": [] }).to_string()),
        )
        .unwrap();
    aborted.push(vec![1, 2, 3]).unwrap();
    aborted.abort().unwrap();
    assert_eq!(
        parse(&jazz.all(json!({ "table": "things" }).to_string()).unwrap())
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(aborted.push(vec![4]).is_err());
}

/// The checks and the C ABI: an upload's row naming an id, and an upload in
/// a transaction, are refused (it would escape the rollback); a dropped
/// UniFFI upload aborts; `uploadBegin`/`Push`/`Finish`/`Abort` through
/// `jazz_call`, and closing the app with an upload open.
#[test]
fn uploads_refuse_what_would_escape_and_work_through_the_c_abi() {
    use jazz_ffi::c_abi::{jazz_call, jazz_close, jazz_open, jazz_string_free};
    use std::ffi::{CStr, CString};
    let jazz = JazzHandle::open(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let with_id = json!({ "id": "01a1e200-0000-7000-8000-000000000021", "label": "x", "count": 1, "flag": true, "tags": [] });
    assert!(
        jazz.clone()
            .begin_upload(
                "things".into(),
                "blob".into(),
                "insert".into(),
                None,
                Some(with_id.to_string())
            )
            .is_err()
    );
    {
        let dropped = jazz
            .clone()
            .begin_upload(
                "things".into(),
                "blob".into(),
                "insert".into(),
                None,
                Some(
                    json!({ "label": "dropped", "count": 1, "flag": true, "tags": [] }).to_string(),
                ),
            )
            .unwrap();
        dropped.push(vec![0; 1024]).unwrap();
    }
    assert_eq!(
        parse(&jazz.all(json!({ "table": "things" }).to_string()).unwrap()),
        json!([])
    );
    jazz.shutdown().unwrap();

    let config = CString::new(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let mut err = std::ptr::null_mut();
    let h = unsafe { jazz_open(config.as_ptr(), &mut err) };
    let call =
        |method: &str, args: serde_json::Value| -> Result<serde_json::Value, serde_json::Value> {
            let (method, args) = (
                CString::new(method).unwrap(),
                CString::new(args.to_string()).unwrap(),
            );
            let mut err = std::ptr::null_mut();
            let out = unsafe { jazz_call(h, method.as_ptr(), args.as_ptr(), &mut err) };
            let take = |text: *mut std::ffi::c_char| {
                let copy = unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned();
                unsafe { jazz_string_free(text) };
                parse(&copy)
            };
            if out.is_null() {
                Err(take(err))
            } else {
                Ok(take(out))
            }
        };
    let row = json!({ "label": "c", "count": 1, "flag": true, "tags": [] });
    let tx = call("txBegin", json!({})).unwrap()["tx"].clone();
    assert!(
        call(
            "uploadBegin",
            json!({ "table": "things", "column": "blob", "row": row, "tx": tx })
        )
        .is_err()
    );
    call("txRollback", json!({ "tx": tx })).unwrap();
    let upload = call(
        "uploadBegin",
        json!({ "table": "things", "column": "blob", "row": row }),
    )
    .unwrap()["upload"]
        .clone();
    call("uploadPush", json!({ "upload": upload, "bytes": "AQID" })).unwrap();
    assert!(
        call(
            "uploadPush",
            json!({ "upload": upload, "bytes": "not base64!" })
        )
        .is_err()
    );
    let stored = call("uploadFinish", json!({ "upload": upload, "tier": "local" })).unwrap();
    assert_eq!(stored["blob"], "AQID");
    assert!(call("uploadPush", json!({ "upload": upload, "bytes": "AQID" })).is_err());
    // With "handle", the row comes with the transaction to follow its
    // upload by; a value held inline has none to follow.
    let handled = call(
        "uploadBegin",
        json!({ "table": "things", "column": "blob", "row": row }),
    )
    .unwrap()["upload"]
        .clone();
    call("uploadPush", json!({ "upload": handled, "bytes": "AQID" })).unwrap();
    let finished = call("uploadFinish", json!({ "upload": handled, "handle": true })).unwrap();
    assert_eq!(finished["row"]["blob"], "AQID", "{finished}");
    let transaction = finished["transaction"].as_str().expect("a transaction");
    assert_eq!(
        call("transferProgress", json!({ "transaction": transaction })).unwrap(),
        json!(null)
    );
    let aborted = call(
        "uploadBegin",
        json!({ "table": "things", "column": "blob", "row": row }),
    )
    .unwrap()["upload"]
        .clone();
    call("uploadAbort", json!({ "upload": aborted })).unwrap();
    // Closing with an upload still open.
    let open = call(
        "uploadBegin",
        json!({ "table": "things", "column": "blob", "row": row }),
    )
    .unwrap()["upload"]
        .clone();
    call("uploadPush", json!({ "upload": open, "bytes": "AQID" })).unwrap();
    assert_eq!(
        call("all", json!({ "query": { "table": "things" } }))
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        2
    );
    unsafe { jazz_close(h) };
}

struct States(Mutex<mpsc::Sender<serde_json::Value>>);
impl StateListener for States {
    fn on_change(&self, state_json: String) {
        let _ = self.0.lock().unwrap().send(parse(&state_json));
    }
}

/// An upload's progress reaches `transfers` and the `transfers` watch,
/// named by its transaction, until it is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uploads_progress_is_reported_until_done() {
    let app_id = jazz_app_support::AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let config = json!({
        "app": KITCHEN_APP,
        "permissions": json!({ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
            "tables": { "things": {
            "read": "true", "insert": "true", "update": "true", "delete": "true" } } })
            .to_string(),
        "appId": app_id.to_string(),
        "serverUrl": server.base_url(),
        "backendSecret": server.backend_secret(),
        "adminSecret": server.admin_secret(),
        "session": { "issuer": "jazz:backend", "subject": "uploader" },
        "contract": 2,
    })
    .to_string();
    tokio::task::spawn_blocking(move || {
        let jazz = JazzHandle::open(config).unwrap();
        assert_eq!(parse(&jazz.transfers().unwrap()), json!([]));
        let (sender, changes) = mpsc::channel();
        let watch = jazz
            .watch_transfers(Arc::new(States(Mutex::new(sender))))
            .unwrap();
        let bytes: Vec<u8> = (0..3_000_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        let upload = jazz
            .clone()
            .begin_upload(
                "things".into(),
                "blob".into(),
                "insert".into(),
                None,
                Some(json!({ "label": "big", "count": 1, "flag": true, "tags": [] }).to_string()),
            )
            .unwrap();
        for piece in bytes.chunks(256 * 1024) {
            upload.push(piece.to_vec()).unwrap();
        }
        upload.finish().unwrap();
        let transaction = upload.transaction().expect("the upload's transaction");
        jazz.wait_for_sync("global".into()).unwrap();

        // The watch reports the upload until it is done.
        let mut last = None;
        while let Ok(reported) = changes.recv_timeout(Duration::from_secs(10)) {
            let transfer = reported.as_array().unwrap()[0].clone();
            assert_eq!(transfer["direction"], "upload", "{transfer}");
            assert_eq!(transfer["transaction"], transaction, "{transfer}");
            // In the value's bytes, however its leaves are stored.
            assert_eq!(transfer["totalBytes"], bytes.len(), "{transfer}");
            let done = transfer["state"] == "done";
            last = Some(transfer);
            if done {
                break;
            }
        }
        let last = last.expect("a report");
        assert_eq!(last["doneBytes"], last["totalBytes"], "{last}");
        assert_eq!(
            parse(&jazz.transfer_progress(transaction.clone()).unwrap()),
            {
                let mut progress = last.clone();
                let fields = progress.as_object_mut().unwrap();
                fields.remove("transaction");
                fields.remove("direction");
                progress
            }
        );
        let listed = parse(&jazz.transfers().unwrap());
        assert_eq!(listed.as_array().unwrap().last(), Some(&last), "{listed}");

        watch.cancel();
        jazz.shutdown().unwrap();
    })
    .await
    .unwrap();
}
