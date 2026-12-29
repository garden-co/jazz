//! A device whose upload is stuck gets out by itself: the app copies what the
//! server lacks, deletes the store and saves the copies.

#[path = "bindings/drafts.rs"]
mod bindings;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use bindings::{Document, DocumentUpdate, NewDocument, documents};
use futures::StreamExt;
use jazz_app_support::{
    AppFiles, AppId, Backend, Branch, Config, Jazz, ObjectId, ReadTier, Storage,
};
use jazz_server::JazzServer;

/// A title of about 90 kB, stored apart from its row.
fn long(word: &str) -> String {
    (0..9_000)
        .map(|index| format!("{word} {index}\n"))
        .collect()
}

/// Every document as stored, with its branch: `None` once deleted.
type Documents = BTreeMap<(String, ObjectId), Option<String>>;

async fn read(jazz: &Jazz, tier: ReadTier) -> Documents {
    let all = documents::query().include_deleted();
    let all: Vec<Document> = jazz.all_with(all, tier).await.unwrap();
    let there: Vec<Document> = jazz.all_with(documents::query(), tier).await.unwrap();
    let deleted = all.into_iter().map(|row| ((row.branch, row.id), None));
    let there = there
        .into_iter()
        .map(|row| ((row.branch, row.id), Some(row.title)));
    deleted.chain(there).collect()
}

/// The parts of long texts the closed store in `dir` holds, once it lost
/// `remove`, as a disk error and a later edit make it.
fn parts(dir: &Path, remove: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let store = rusqlite::Connection::open(dir.join("jazz.sqlite")).unwrap();
    for hash in remove {
        store
            .execute("DELETE FROM _jazz_lv_node WHERE hash = ?1", [hash])
            .unwrap();
    }
    let mut read = store.prepare("SELECT hash FROM _jazz_lv_node").unwrap();
    let hashes = read.query_map([], |row| row.get(0)).unwrap();
    hashes.map(Result::unwrap).collect()
}

/// Alice's device loses the first text of a new document. She goes on
/// offline: she renames, deletes and adds documents, on `main` and in a
/// draft, and Bob changes another one. Online, her app hears once that the outcome of the first write is
/// unknown. Comparing its rows with the server's names all that waits; saved
/// again from a new store, it reaches Bob.
///
/// ```text
/// alice: new "first" ─ edit "second" ─ (store loses "first") ─ later edits
/// online: outcome_unknown ─ local rows − server rows = copies
/// delete store ─► open ─► save copies ─► server ─► bob
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_device_saves_what_the_server_lacks_from_a_new_store() {
    let app_id = AppId::random();
    let server = JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let data = tempfile::tempdir().unwrap();
    let open = |user: &'static str, storage: Storage| {
        let files = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/drafts");
        let backend = Backend::new(server.backend_secret(), server.admin_secret(), user);
        let config = Config::new(app_id)
            .server(server.base_url())
            .storage(storage)
            .backend(backend);
        async move {
            Jazz::open(AppFiles::read(files).unwrap(), config)
                .await
                .unwrap()
        }
    };
    let store = || Storage::Dir(data.path().into());
    let over_main = || Branch::from("draft").over("main");
    let title = |title: &str| DocumentUpdate {
        title: Some(title.into()),
        ..Default::default()
    };

    let alice = open("alice", store()).await;
    let mut ids = Vec::new();
    for name in ["kept", "renamed", "dropped", "drafted", "hidden"] {
        let new = NewDocument::new("main", name);
        ids.push(alice.insert(new).await.unwrap().id);
    }
    let [kept, renamed, dropped, drafted, hidden] = ids[..] else {
        unreachable!()
    };
    alice.wait_for_sync().await.unwrap();
    alice.disconnect().await.unwrap();
    let note = NewDocument::new("main", long("first"));
    let note = alice.insert(note).await.unwrap().id;
    alice.shutdown().await.unwrap();
    let first = parts(data.path(), &[]);
    assert!(!first.is_empty());

    let alice = open("alice", store()).await;
    alice.disconnect().await.unwrap();
    alice.update(note, title(&long("second"))).await.unwrap();
    alice.shutdown().await.unwrap();
    parts(data.path(), &first);

    let alice = open("alice", store()).await;
    alice.disconnect().await.unwrap();
    alice.update(renamed, title("renamed again")).await.unwrap();
    alice.delete::<Document>(dropped).await.unwrap();
    let draft = alice.on_branch(over_main());
    draft.update(drafted, title("in the draft")).await.unwrap();
    draft.delete::<Document>(hidden).await.unwrap();
    let added = NewDocument::new("draft", "added");
    let added = draft.insert(added).await.unwrap().id;
    alice.shutdown().await.unwrap();

    let bob = open("bob", Storage::Memory).await;
    let main = bob.on_branch("main");
    read(&bob, ReadTier::Remote).await;
    main.update(kept, title("kept by bob")).await.unwrap();
    bob.wait_for_sync().await.unwrap();

    let alice = open("alice", store()).await;
    let mut errors = alice.mutation_errors().await.unwrap();
    let waited = tokio::time::timeout(Duration::from_secs(20), alice.wait_for_sync()).await;
    waited.expect("the wait ends").unwrap_err();
    let error = errors.next().await.unwrap();
    assert_eq!(error.code, "outcome_unknown");
    // The server first: a local read answers with what is there, so taken
    // first it would name rows that others changed since.
    let remote = read(&alice, ReadTier::Remote).await;
    let local = read(&alice, ReadTier::LocalFirst).await;
    let copies: Documents = local
        .clone()
        .into_iter()
        .filter(|(at, row)| remote.get(at) != Some(row))
        .collect();
    let at = |branch: &str, id| (branch.to_owned(), id);
    let expected = Documents::from([
        (at("main", note), Some(long("second"))),
        (at("main", renamed), Some("renamed again".into())),
        (at("main", dropped), None),
        (at("draft", drafted), Some("in the draft".into())),
        (at("draft", hidden), None),
        (at("draft", added), Some("added".into())),
    ]);
    assert!(copies == expected, "{:?}", copies.keys());
    alice.delete_client_storage().await.unwrap();

    let alice = open("alice", store()).await;
    for ((branch, id), title) in copies {
        let view = match branch.as_str() {
            "main" => alice.on_branch("main"),
            draft => alice.on_branch(Branch::from(draft).over("main")),
        };
        match title {
            Some(title) => {
                let row = NewDocument::new(branch, title);
                view.upsert(id, row).await.unwrap();
            }
            None => view.delete::<Document>(id).await.unwrap(),
        }
    }
    alice.wait_for_sync().await.unwrap();
    assert!(read(&alice, ReadTier::Remote).await == local);

    let titles = |rows: Vec<Document>| {
        let mut titles: Vec<String> = rows.into_iter().map(|row| row.title).collect();
        titles.sort();
        titles
    };
    let second = long("second");
    let main = main.all_with(documents::query(), ReadTier::Remote).await;
    assert!(
        titles(main.unwrap()) == ["drafted", "hidden", "kept by bob", "renamed again", &second]
    );
    let draft = bob.on_branch(over_main());
    let draft = draft.all_with(documents::query(), ReadTier::Remote).await;
    let expected = [
        "added",
        "in the draft",
        "kept by bob",
        "renamed again",
        &second,
    ];
    assert!(titles(draft.unwrap()) == expected);
    for jazz in [alice, bob] {
        jazz.shutdown().await.unwrap();
    }
    server.shutdown().await;
}
