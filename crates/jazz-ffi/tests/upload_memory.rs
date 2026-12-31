//! jazz-ffi: what finishing a streamed upload holds in memory. A test binary
//! of its own with one test, as it counts every byte the process allocates.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::ffi::{CStr, CString, c_char};
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;
use common::*;
use jazz_ffi::c_abi::{JazzHandle, jazz_call, jazz_close, jazz_open, jazz_string_free};
use serde_json::{Value, json};

/// Counts the bytes held now, and the most held since [`peak_of`] began.
/// Bytes asked for, not the process's size: the same on every machine.
struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    let held = HELD.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(held, Ordering::Relaxed);
}

// SAFETY: every call goes to `System` as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// What `run` returns, and the most it held beyond what was held before it.
fn peak_of<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = HELD.load(Ordering::SeqCst);
    PEAK.store(before, Ordering::SeqCst);
    let out = run();
    (out, PEAK.load(Ordering::SeqCst).saturating_sub(before))
}

fn call(h: *mut JazzHandle, method: &str, args: Value) -> Value {
    let (method, args) = (
        CString::new(method).unwrap(),
        CString::new(args.to_string()).unwrap(),
    );
    let mut err = std::ptr::null_mut();
    let out = unsafe { jazz_call(h, method.as_ptr(), args.as_ptr(), &mut err) };
    let take = |text: *mut c_char| {
        let copy = unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned();
        unsafe { jazz_string_free(text) };
        copy
    };
    assert!(!out.is_null(), "{}", take(err));
    parse(&take(out))
}

const PIECE: usize = 256 * 1024;
const PIECES: usize = 64;
const SIZE: usize = PIECE * PIECES;

/// Bytes that don't repeat, a piece at a time: equal pieces would be stored
/// once.
struct File(u64);

impl File {
    fn piece(&mut self) -> Vec<u8> {
        (0..PIECE)
            .map(|_| {
                self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
                (self.0 >> 56) as u8
            })
            .collect()
    }
}

fn assert_not_read_back(finish: &str, held: usize) {
    println!("{finish}: finishing held {held} bytes of a {SIZE} byte file");
    assert!(
        held < SIZE / 4,
        "{finish}: finishing held {held} bytes of a {SIZE} byte file"
    );
}

/// alice streams a 16 MiB file into a new row, then another over it, and
/// asks each finish for the row's id alone, through the C ABI and then
/// through UniFFI: it holds only a small part of the file, so it didn't read
/// the row back. Reading the row, which loads the file, shows that the count
/// would have seen it.
///
/// ```
/// alice ──push × 64──► staged ──finish for the id──► id (file not read)
///                                └──one──► the row (file read)
/// ```
#[test]
fn a_finish_that_answers_the_id_does_not_read_the_file_back() {
    let config = CString::new(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let mut err = std::ptr::null_mut();
    let alice = unsafe { jazz_open(config.as_ptr(), &mut err) };
    assert!(!alice.is_null());
    let mut file = File(1);
    let row = json!({ "label": "film", "count": 1, "flag": true, "tags": [] });
    let mut begin = json!({ "table": "things", "column": "blob", "row": row });
    for kind in ["insert", "update"] {
        let begun = call(alice, "uploadBegin", begin.clone());
        for _ in 0..PIECES {
            let bytes = base64::engine::general_purpose::STANDARD.encode(file.piece());
            call(
                alice,
                "uploadPush",
                json!({ "upload": begun["upload"], "bytes": bytes }),
            );
        }
        let (answer, held) = peak_of(|| {
            call(
                alice,
                "uploadFinish",
                json!({ "upload": begun["upload"], "answer": "id" }),
            )
        });
        assert_not_read_back(&format!("C {kind}"), held);
        assert_eq!(answer, json!({ "id": begun["id"] }));
        begin = json!({
            "table": "things", "column": "blob", "kind": "update", "id": answer["id"],
        });
    }
    let (stored, held) = peak_of(|| call(alice, "one", json!({ "query": { "table": "things" } })));
    assert_eq!(
        stored["blob"].as_str().map(str::len),
        Some(SIZE.div_ceil(3) * 4)
    );
    assert!(held > SIZE, "reading the row held only {held} bytes");
    unsafe { jazz_close(alice) };

    let alice = jazz_ffi::JazzHandle::open(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let (mut id, mut fields) = (None, Some(row.to_string()));
    for kind in ["insert", "update"] {
        let upload = alice
            .clone()
            .begin_upload(
                "things".into(),
                "blob".into(),
                kind.into(),
                id.take(),
                fields.take(),
            )
            .unwrap();
        for _ in 0..PIECES {
            upload.push(file.piece()).unwrap();
        }
        let (answer, held) = peak_of(|| upload.finish_id().unwrap());
        assert_not_read_back(&format!("UniFFI {kind}"), held);
        assert_eq!(answer, upload.row_id());
        id = Some(answer);
    }
    alice.shutdown().unwrap();
}
