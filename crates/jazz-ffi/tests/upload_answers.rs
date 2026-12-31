//! jazz-ffi: what `uploadBegin` and `uploadFinish` answer, through the C ABI
//! as Go calls it and the UniFFI surface as Swift does.

mod common;

use std::ffi::{CStr, CString, c_char};
use std::time::{Duration, Instant};

use common::*;
use jazz_ffi::c_abi::{self, jazz_call, jazz_close, jazz_open, jazz_string_free};
use serde_json::{Value, json};

/// An app opened through the C ABI.
struct Host(*mut c_abi::JazzHandle);
// SAFETY: a handle may be called from several threads (the header says so).
unsafe impl Sync for Host {}

impl Host {
    fn open(config: &str) -> Self {
        let config = CString::new(config).unwrap();
        let mut err = std::ptr::null_mut();
        let handle = unsafe { jazz_open(config.as_ptr(), &mut err) };
        assert!(!handle.is_null(), "{}", take(err));
        Self(handle)
    }

    /// The answer's text, or the error's JSON.
    fn call(&self, method: &str, args: Value) -> Result<String, Value> {
        let (method, args) = (
            CString::new(method).unwrap(),
            CString::new(args.to_string()).unwrap(),
        );
        let mut err = std::ptr::null_mut();
        let out = unsafe { jazz_call(self.0, method.as_ptr(), args.as_ptr(), &mut err) };
        if out.is_null() {
            Err(parse(&take(err)))
        } else {
            Ok(take(out))
        }
    }

    /// Begins an upload and pushes `bytes` (base64): `uploadBegin`'s answer.
    fn upload(&self, begin: Value, bytes: &str) -> Value {
        let begun = parse(&self.call("uploadBegin", begin).unwrap());
        self.call(
            "uploadPush",
            json!({ "upload": begun["upload"], "bytes": bytes }),
        )
        .unwrap();
        begun
    }

    fn row(&self, table: &str, id: &Value) -> Value {
        let query = json!({ "table": table,
            "where": [{ "column": "id", "op": "eq", "value": id }] });
        parse(&self.call("one", json!({ "query": query })).unwrap())
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        unsafe { jazz_close(self.0) };
    }
}

fn take(text: *mut c_char) -> String {
    let copy = unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned();
    unsafe { jazz_string_free(text) };
    copy
}

fn with(mut args: Value, more: &Value) -> Value {
    for (name, value) in more.as_object().unwrap() {
        args[name] = value.clone();
    }
    args
}

fn local_app() -> String {
    json!({ "app": KITCHEN_APP, "contract": 2 }).to_string()
}

fn thing() -> Value {
    json!({ "label": "c", "count": 1, "flag": true, "tags": [] })
}

fn new_thing() -> Value {
    json!({ "table": "things", "column": "blob", "row": thing() })
}

/// Without `"answer"`, or with the row asked for by name, a finish answers
/// the whole row, spelled as it always was. As for every call, an argument
/// name it doesn't know changes nothing.
#[test]
fn a_finish_answers_the_row_unless_asked_for_the_id() {
    let alice = Host::open(&local_app());
    for options in [
        json!({}),
        json!({ "answer": null }),
        json!({ "answer": "row" }),
        json!({ "anser": "id" }),
    ] {
        let begun = alice.upload(new_thing(), "AQID");
        let answer = alice
            .call(
                "uploadFinish",
                with(json!({ "upload": begun["upload"] }), &options),
            )
            .unwrap();
        let id = parse(&answer)["id"].as_str().unwrap().to_owned();
        assert_eq!(
            answer,
            format!(
                r#"{{"at":null,"big":null,"blob":"AQID","count":1,"flag":true,"id":"{id}","label":"c","level":"low","meta":null,"ratio":null,"ref":null,"tags":[]}}"#
            ),
            "{options}"
        );
        assert_eq!(begun["id"], id, "{options}");
    }
}

/// `uploadBegin` names the row before a byte is pushed: a new row's id, or
/// the one given. A library that answers no `"id"` there doesn't know
/// `"answer"` either.
#[test]
fn a_begin_answers_the_rows_id() {
    let alice = Host::open(&local_app());
    let begun = alice.upload(new_thing(), "AQID");
    let id = begun["id"].as_str().expect("the new row's id");
    assert_eq!(begun, json!({ "upload": begun["upload"], "id": id }));
    // Nothing is written until the finish.
    assert_eq!(alice.row("things", &begun["id"]), Value::Null);
    alice
        .call("uploadFinish", json!({ "upload": begun["upload"] }))
        .unwrap();
    assert_eq!(alice.row("things", &begun["id"])["blob"], "AQID");
    let given = json!("01a1e200-0000-7000-8000-000000000031");
    for (kind, id) in [("update", &begun["id"]), ("upsert", &given)] {
        let mut begin = with(new_thing(), &json!({ "kind": kind, "id": id }));
        if kind == "update" {
            begin["row"] = Value::Null;
        }
        let begun = alice.upload(begin, "AQID");
        assert_eq!(&begun["id"], id, "{kind}");
        alice
            .call("uploadAbort", json!({ "upload": begun["upload"] }))
            .unwrap();
    }
}

/// An answer the library doesn't know is refused by name, and before the
/// finish begins: the upload is still open, and finishes.
#[test]
fn a_finish_refuses_an_unknown_answer_by_name() {
    let alice = Host::open(&local_app());
    let begun = alice.upload(new_thing(), "AQID");
    for (options, named) in [
        (json!({ "answer": "ids" }), "\"ids\""),
        (json!({ "answer": 1 }), "\"answer\""),
    ] {
        let refused = alice
            .call(
                "uploadFinish",
                with(json!({ "upload": begun["upload"] }), &options),
            )
            .expect_err("an unknown answer");
        assert_eq!(refused["kind"], "refused", "{refused}");
        let message = refused["message"].as_str().unwrap();
        assert!(message.contains(named), "{message}");
    }
    assert_eq!(alice.row("things", &begun["id"]), Value::Null);
    let answer = alice.call(
        "uploadFinish",
        json!({ "upload": begun["upload"], "answer": "id" }),
    );
    assert_eq!(answer, Ok(json!({ "id": begun["id"] }).to_string()));
    assert_eq!(alice.row("things", &begun["id"])["blob"], "AQID");
}

/// The same through UniFFI, as Swift calls it: `row_id` names a new row and
/// an updated one, and `finish_id` answers it with the value written.
#[test]
fn a_uniffi_upload_finishes_with_the_id() {
    let alice = jazz_ffi::JazzHandle::open(local_app()).unwrap();
    let begin = |kind: &str, id: Option<String>, row: Option<Value>| {
        alice
            .clone()
            .begin_upload(
                "things".into(),
                "blob".into(),
                kind.into(),
                id,
                row.map(|row| row.to_string()),
            )
            .unwrap()
    };
    let stored = |id: &str| {
        let query = json!({ "table": "things",
            "where": [{ "column": "id", "op": "eq", "value": id }] });
        alice
            .one(query.to_string())
            .unwrap()
            .map(|row| parse(&row)["blob"].clone())
    };
    let insert = begin("insert", None, Some(thing()));
    let id = insert.row_id();
    insert.push(vec![1, 2, 3]).unwrap();
    assert_eq!(stored(&id), None);
    assert_eq!(insert.finish_id().unwrap(), id);
    assert_eq!(stored(&id), Some(json!("AQID")));
    let update = begin("update", Some(id.clone()), None);
    assert_eq!(update.row_id(), id);
    update.push(vec![4, 5, 6]).unwrap();
    assert_eq!(update.finish_id().unwrap(), id);
    assert_eq!(stored(&id), Some(json!("BAUG")));
    // Finished: neither answer can be had again.
    assert!(update.finish_id().is_err());
    assert!(update.finish().is_err());
}

/// alice's local app: a finish that can't be made fails alike whichever
/// answer it was asked for, and leaves the same rows.
#[test]
fn a_finish_fails_alike_with_either_answer() {
    let failures = |options: Value| {
        let alice = Host::open(&local_app());
        let mut failures = Vec::new();
        let mut fails = |case: &str, begun: &Value, more: Value| {
            let args = with(with(json!({ "upload": begun["upload"] }), &options), &more);
            let error = alice.call("uploadFinish", args).expect_err(case);
            let message = error["message"].as_str().unwrap();
            // The ids differ from run to run.
            let message = message
                .replace(begun["id"].as_str().unwrap(), "<row>")
                .replace(begun["upload"].as_str().unwrap(), "<upload>");
            failures.push((case.to_owned(), error["kind"].clone(), message));
        };
        let kept = alice.upload(new_thing(), "AQID");
        fails("a server's tier", &kept, json!({ "tier": "global" }));
        fails("a tier not known", &kept, json!({ "tier": "edge" }));
        fails("in a transaction", &kept, json!({ "tx": "1" }));
        alice
            .call(
                "uploadFinish",
                with(json!({ "upload": kept["upload"] }), &options),
            )
            .unwrap();
        fails("finished already", &kept, json!({}));
        let aborted = alice.upload(new_thing(), "AQID");
        alice
            .call("uploadAbort", json!({ "upload": aborted["upload"] }))
            .unwrap();
        fails("aborted", &aborted, json!({}));
        let update = json!({ "table": "things", "column": "blob",
            "kind": "update", "id": kept["id"] });
        let late = alice.upload(update, "BAUG");
        alice
            .call("delete", json!({ "table": "things", "id": kept["id"] }))
            .unwrap();
        fails("the row deleted meanwhile", &late, json!({}));
        let rows = alice
            .call("all", json!({ "query": { "table": "things" } }))
            .unwrap();
        assert_eq!(rows, "[]", "{options}");
        failures
    };
    let row = failures(json!({}));
    assert_eq!(row.len(), 6);
    assert_eq!(failures(json!({ "answer": "id" })), row);
}

/// alice's backend uploads the name of a new show, then replaces it, each at
/// both tiers, and asks for the id; another client of hers reads the row
/// from the server. bob, not in her show's crew, uploads a task to it:
/// refused as `permission`, whichever answer he asked for.
///
/// ```
/// alice ──finish (tier global, answer id)──► server ──► id
/// bob   ──finish (tier global, answer id)──► server ──policy ✗──► permission
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finish_answers_the_id_at_either_tier() {
    let app_id = jazz_app_support::AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let config = |subject: &str| {
        let mut config = parse(&backend_config(&server, &app_id.to_string(), subject));
        config["contract"] = json!(2);
        config.to_string()
    };
    let (writer, reader, bob) = (config("alice"), config("alice"), config("bob"));
    let result = tokio::task::spawn_blocking(move || {
        let alice = Host::open(&writer);
        let account = parse(&alice.call("account", json!({})).unwrap());
        let mut fields = parse(&show(account.as_str().unwrap()));
        fields.as_object_mut().unwrap().remove("name");
        let mut last = Value::Null;
        for tier in ["local", "global"] {
            let mut begin = json!({ "table": "shows", "column": "name", "row": fields });
            // "Gala", then "Ball".
            for (bytes, name) in [("R2FsYQ==", "Gala"), ("QmFsbA==", "Ball")] {
                let begun = alice.upload(begin, bytes);
                let answer = alice.call(
                    "uploadFinish",
                    json!({ "upload": begun["upload"], "tier": tier, "answer": "id" }),
                );
                assert_eq!(
                    answer,
                    Ok(json!({ "id": begun["id"] }).to_string()),
                    "{tier}"
                );
                assert_eq!(alice.row("shows", &begun["id"])["name"], name, "{tier}");
                begin = json!({ "table": "shows", "column": "name",
                    "kind": "update", "id": begun["id"] });
                last = begun["id"].clone();
            }
        }
        // Another client of hers reads it from the server.
        let elsewhere = Host::open(&reader);
        let query = json!({ "table": "shows",
            "where": [{ "column": "id", "op": "eq", "value": last }] });
        let stored = elsewhere
            .call("one", json!({ "query": query, "tier": "remote" }))
            .unwrap();
        assert_eq!(parse(&stored)["name"], "Ball");

        let bob = Host::open(&bob);
        let mut fields = parse(&task(last.as_str().unwrap(), "", 1.0));
        fields.as_object_mut().unwrap().remove("title");
        let refusals: Vec<Value> = [json!({}), json!({ "answer": "id" })]
            .iter()
            .map(|options| {
                let begin = json!({ "table": "tasks", "column": "title", "row": fields });
                let begun = bob.upload(begin, "U25lYWt5");
                bob.call(
                    "uploadFinish",
                    with(
                        json!({ "upload": begun["upload"], "tier": "global" }),
                        options,
                    ),
                )
                .expect_err("not bob's show")
            })
            .collect();
        assert_eq!(refusals[0]["kind"], "permission", "{}", refusals[0]);
        assert_eq!(refusals[0], refusals[1]);
    })
    .await;
    server.shutdown().await;
    result.unwrap();
}

/// Offline, alice finishes an upload at tier `global`: whichever answer she
/// asked for, it waits for the server. Her write is made, so she cancels the
/// call, which ends its wait on the server and nothing else: it fails with
/// the write `queued`. Had it not been waiting, it would have answered.
/// Online again, the write reaches the server.
///
/// ```
/// alice ──finish (tier global)──► committed here ──✗ offline   server
///   └──cancel──► interrupted, queued
/// alice ──reconnect─────────────► waitForSync ───────────────► server
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_finish_waits_for_the_server_with_either_answer() {
    let app_id = jazz_app_support::AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let mut config = parse(&backend_config(&server, &app_id.to_string(), "alice"));
    config["contract"] = json!(2);
    let config = config.to_string();
    let result = tokio::task::spawn_blocking(move || {
        let alice = Host::open(&config);
        let account = parse(&alice.call("account", json!({})).unwrap());
        let mut fields = parse(&show(account.as_str().unwrap()));
        fields.as_object_mut().unwrap().remove("name");
        for options in [json!({}), json!({ "answer": "id" })] {
            alice.call("disconnect", json!({})).unwrap();
            let begin = json!({ "table": "shows", "column": "name", "row": fields });
            let begun = alice.upload(begin, "R2FsYQ==");
            let control = parse(&alice.call("callBegin", json!({})).unwrap());
            let finish = json!({ "upload": begun["upload"], "tier": "global",
                "call": control["call"] });
            let finish = with(finish, &options);
            let finished = std::thread::scope(|scope| {
                let alice = &alice;
                let finishing = scope.spawn(move || alice.call("uploadFinish", finish));
                let deadline = Instant::now() + Duration::from_secs(30);
                while parse(&alice.call("syncStatus", json!({})).unwrap())["pendingUploads"] != 1 {
                    assert!(Instant::now() < deadline, "{options}: never written");
                    std::thread::sleep(Duration::from_millis(5));
                }
                alice.call("cancel", control.clone()).unwrap();
                finishing.join().unwrap()
            });
            let interrupted = finished.expect_err("answered without the server");
            assert_eq!(interrupted["kind"], "interrupted", "{interrupted}");
            assert_eq!(interrupted["queued"], true, "{interrupted}");
            alice.call("callEnd", control).unwrap();

            alice.call("reconnect", json!({})).unwrap();
            alice
                .call("waitForSync", json!({ "tier": "global" }))
                .unwrap();
            assert_eq!(alice.row("shows", &begun["id"])["name"], "Gala");
        }
    })
    .await;
    server.shutdown().await;
    result.unwrap();
}
