package jazz

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"
	"unsafe"
)

// memoryStore is a private store in memory, as a host's would be over a file.
type memoryStore struct {
	scopes map[string]*memoryScope
	next   uint64
}

type memoryScope struct {
	incarnation uint64
	docs        map[string]Stored
}

func newMemoryStore() *memoryStore { return &memoryStore{scopes: map[string]*memoryScope{}} }

func (m *memoryStore) OpenScope(scope string) (uint64, error) {
	if s, ok := m.scopes[scope]; ok {
		return s.incarnation, nil
	}
	m.next++
	m.scopes[scope] = &memoryScope{incarnation: m.next * 7919, docs: map[string]Stored{}}
	return m.scopes[scope].incarnation, nil
}

func (m *memoryStore) Load(scope, doc string) (*Stored, error) {
	s, ok := m.scopes[scope]
	if !ok {
		return nil, nil
	}
	if stored, ok := s.docs[doc]; ok {
		return &stored, nil
	}
	return nil, nil
}

func (m *memoryStore) LoadAll(scope string, incarnation uint64) (map[string]Stored, error) {
	s, ok := m.scopes[scope]
	if !ok || s.incarnation != incarnation {
		return nil, ErrStoreWiped
	}
	documents := make(map[string]Stored, len(s.docs))
	for name, stored := range s.docs {
		documents[name] = stored
	}
	return documents, nil
}

func (m *memoryStore) Save(scope string, incarnation uint64, doc string, bytes []byte, expected *uint64) (uint64, error) {
	s, ok := m.scopes[scope]
	if !ok || s.incarnation != incarnation {
		return 0, ErrStoreWiped
	}
	held, exists := s.docs[doc]
	if (expected == nil) == exists || (exists && held.Revision != *expected) {
		return 0, ErrStoreConflict
	}
	revision := held.Revision + 1
	s.docs[doc] = Stored{Bytes: bytes, Revision: revision}
	return revision, nil
}

func (m *memoryStore) List(scope string) ([]string, error) {
	var names []string
	if s, ok := m.scopes[scope]; ok {
		for name := range s.docs {
			names = append(names, name)
		}
	}
	return names, nil
}

func (m *memoryStore) Delete(scope string) error {
	delete(m.scopes, scope)
	return nil
}

// A real host protects the secret with the platform's key store.
func (m *memoryStore) Protect(secret []byte) ([]byte, error) { return secret, nil }
func (m *memoryStore) Unprotect(blob []byte) ([]byte, error) { return blob, nil }

func ask(t *testing.T, store PrivateStore, request map[string]any) (bool, string) {
	t.Helper()
	text, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return answerStore(store, string(text))
}

// The request contract the Rust runtime speaks: a store written in Go answers
// it with its own typed methods, and conflicts and wiped scopes keep their
// names.
func TestThePrivateStoreAnswersTheRuntimesRequests(t *testing.T) {
	store := newMemoryStore()
	ok, text := ask(t, store, map[string]any{"op": "openScope", "scope": "device"})
	if !ok {
		t.Fatalf("openScope: %s", text)
	}
	var incarnation string
	if err := json.Unmarshal([]byte(text), &incarnation); err != nil {
		t.Fatal(err)
	}
	if n, err := strconv.ParseUint(incarnation, 10, 64); err != nil || n == 0 {
		t.Fatalf("an incarnation is a non-zero decimal: %q", incarnation)
	}
	ok, text = ask(t, store, map[string]any{"op": "load", "scope": "device", "doc": "keys"})
	if !ok || text != "null" {
		t.Fatalf("load of nothing: %v %s", ok, text)
	}
	data := base64.StdEncoding.EncodeToString([]byte("sealed"))
	save := map[string]any{"op": "save", "scope": "device", "incarnation": incarnation, "doc": "keys", "bytes": data, "expected": nil}
	if ok, text = ask(t, store, save); !ok || text != `"1"` {
		t.Fatalf("first save: %v %s", ok, text)
	}
	// The same save again expects no document: a conflict, by name.
	if ok, text = ask(t, store, save); ok || text != "conflict" {
		t.Fatalf("a stale save: %v %s", ok, text)
	}
	save["expected"] = "1"
	if ok, text = ask(t, store, save); !ok || text != `"2"` {
		t.Fatalf("save of the next revision: %v %s", ok, text)
	}
	save["incarnation"] = "1"
	if ok, text = ask(t, store, save); ok || text != "wiped" {
		t.Fatalf("a save into a wiped scope: %v %s", ok, text)
	}
	ok, text = ask(t, store, map[string]any{"op": "load", "scope": "device", "doc": "keys"})
	var loaded map[string]string
	if err := json.Unmarshal([]byte(text), &loaded); err != nil || !ok {
		t.Fatalf("load: %v %s", ok, text)
	}
	if loaded["bytes"] != data || loaded["revision"] != "2" {
		t.Fatalf("load: %v", loaded)
	}
	if ok, text = ask(t, store, map[string]any{"op": "list", "scope": "device"}); !ok || text != `["keys"]` {
		t.Fatalf("list: %v %s", ok, text)
	}
	if ok, text = ask(t, store, map[string]any{"op": "list", "scope": "other"}); !ok || text != `[]` {
		t.Fatalf("list of nothing is an empty list: %v %s", ok, text)
	}
	if ok, _ = ask(t, store, map[string]any{"op": "delete", "scope": "device"}); !ok {
		t.Fatal("delete")
	}
	if ok, text = ask(t, store, map[string]any{"op": "bogus"}); ok {
		t.Fatalf("an unknown operation is refused: %s", text)
	}
	if ok, _ = answerStore(store, "not json"); ok {
		t.Fatal("a request that is not JSON is refused")
	}
}

func TestPrivateStoreSnapshotNegotiation(t *testing.T) {
	store := newMemoryStore()
	store.next = 1 << 43
	scope := "device"
	incarnation, err := store.OpenScope(scope)
	if err != nil {
		t.Fatal(err)
	}
	decimal := strconv.FormatUint(incarnation, 10)
	open := map[string]any{"op": "openScope", "scope": scope, "loadAll": "v1"}
	legacy := struct{ PrivateStore }{store}
	if ok, text := ask(t, legacy, open); !ok || text != `"`+decimal+`"` {
		t.Fatalf("legacy openScope: %v %s", ok, text)
	}
	if ok, text := ask(t, store, open); !ok || text != `{"incarnation":"`+decimal+`","loadAll":"v1"}` {
		t.Fatalf("snapshot openScope: %v %s", ok, text)
	}
	read := map[string]any{"op": "loadAllV1", "scope": scope, "incarnation": decimal}
	if ok, text := ask(t, store, read); !ok || text != `[]` {
		t.Fatalf("empty snapshot: %v %s", ok, text)
	}
	store.scopes[scope].docs["device"] = Stored{Bytes: []byte{0, 128, 255}, Revision: 9007199254740993}
	if ok, text := ask(t, store, read); !ok || text != `[{"bytes":"AID/","doc":"device","revision":"9007199254740993"}]` {
		t.Fatalf("snapshot: %v %s", ok, text)
	}
	if err := store.Delete(scope); err != nil {
		t.Fatal(err)
	}
	if _, err := store.OpenScope(scope); err != nil {
		t.Fatal(err)
	}
	if ok, text := ask(t, store, read); ok || text != "wiped" {
		t.Fatalf("stale snapshot: %v %s", ok, text)
	}
}

func TestEncryptionCodeNamesTheFailure(t *testing.T) {
	err := parseError(`{"kind":"refused","message":"the code differs","code":"approval-code-mismatch"}`)
	if got := EncryptionCode(err); got != "approval-code-mismatch" {
		t.Fatalf("code = %q", got)
	}
	if got := EncryptionCode(&Error{Kind: KindRefused, Message: "encryption (approval-code-mismatch): the code differs"}); got != "" {
		t.Fatalf("code = %q", got)
	}
}

// All three helpers reach the C ABI and preserve its typed failure.
func TestMembershipCallsRequireAnEncryptedApp(t *testing.T) {
	if err := loadFFI(); err != nil {
		t.Skipf("no libjazz_ffi: %v", err)
	}
	app, err := os.ReadFile("../../examples/docs/todo-client-go/jazz.app.json")
	if err != nil {
		t.Skipf("outside the repository: %v", err)
	}
	ctx := context.Background()
	id := "8f3c2a7e-1b4d-4c9e-9a2f-6d5e4c3b2a10"
	db, err := Open(ctx, Config{App: string(app), AppID: id})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	members := db.Encryption()
	_, addErr := members.AddMember(ctx, "todos", id, id, WaitFor(WriteLocal))
	_, listErr := members.ListMembers(ctx, "todos", id)
	_, removeErr := members.RemoveMember(ctx, "todos", id, id)
	for _, call := range []struct {
		name string
		err  error
	}{{"add", addErr}, {"list", listErr}, {"remove", removeErr}} {
		if got := EncryptionCode(call.err); got != "not-declared" {
			t.Errorf("%s: code %q, error %v", call.name, got, call.err)
		}
	}
}

func TestCancelledEncryptedOpenReleasesCallbacksAfterClose(t *testing.T) {
	originalOpen, originalClose := ffi.openEncrypted, ffi.close
	t.Cleanup(func() {
		ffi.openEncrypted, ffi.close = originalOpen, originalClose
	})
	var provider, store uint64
	entered := make(chan struct{})
	allowOpen := make(chan struct{})
	closed := make(chan struct{})
	ffi.openEncrypted = func(_ *byte, _, tokenCtx, _, storeCtx uintptr, _ *uintptr) uintptr {
		provider, store = uint64(tokenCtx), uint64(storeCtx)
		close(entered)
		<-allowOpen
		return 1
	}
	ffi.close = func(_ uintptr) {
		if _, ok := providers.Load(provider); !ok {
			t.Error("token provider was released before native close returned")
		}
		if _, ok := stores.Load(store); !ok {
			t.Error("private store was released before native close returned")
		}
		close(closed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	// The open is cancelled while the native open runs; Open waits for it
	// and closes what it gives before answering.
	go func() {
		<-entered
		cancel()
		time.Sleep(10 * time.Millisecond)
		close(allowOpen)
	}()
	db, err := open(ctx, Config{
		Auth:       Token(func(context.Context, TokenReason) (string, error) { return "", nil }),
		Encryption: &EncryptionConfig{Store: newMemoryStore()},
	})
	if db != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled open returned db %v, err %v", db, err)
	}
	select {
	case <-closed:
	default:
		t.Fatal("native close had not run when Open returned")
	}
	_, hasProvider := providers.Load(provider)
	_, hasStore := stores.Load(store)
	if hasProvider || hasStore {
		t.Error("cancelled open retained its callback registrations")
	}
}

func TestEncryptedOpenCancelledBeforehandReturnsAtOnce(t *testing.T) {
	originalOpen, originalClose := ffi.openEncrypted, ffi.close
	t.Cleanup(func() {
		ffi.openEncrypted, ffi.close = originalOpen, originalClose
	})
	// A native open that never ends by itself: Open mustn't wait for it.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ffi.openEncrypted = func(_ *byte, _, _, _, _ uintptr, _ *uintptr) uintptr {
		t.Error("a cancelled Open began a native open")
		<-release
		return 1
	}
	ffi.close = func(uintptr) { t.Error("a cancelled Open closed a handle") }
	registered := func() (n int) {
		count := func(_, _ any) bool { n++; return true }
		providers.Range(count)
		stores.Range(count)
		return n
	}
	before := registered()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	type result struct {
		db  *DB
		err error
	}
	returned := make(chan result, 1)
	go func() {
		db, err := open(ctx, Config{
			Auth:       Token(func(context.Context, TokenReason) (string, error) { return "", nil }),
			Encryption: &EncryptionConfig{Store: newMemoryStore()},
		})
		returned <- result{db, err}
	}()
	select {
	case r := <-returned:
		if r.db != nil || !errors.Is(r.err, context.Canceled) {
			t.Errorf("cancelled open returned db %v, err %v", r.db, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an Open cancelled beforehand waited for the native open")
	}
	if after := registered(); after != before {
		t.Errorf("cancelled open retained callback registrations: %d before, %d after", before, after)
	}
}

func TestEncryptedShutdownReleasesCallbacksAfterDraining(t *testing.T) {
	originalCall, originalClose := ffi.call, ffi.close
	t.Cleanup(func() { ffi.call, ffi.close = originalCall, originalClose })
	db := &DB{handle: 1, provider: nextProvider.Add(1), store: nextStore.Add(1)}
	providers.Store(db.provider, TokenProvider(func(context.Context, TokenReason) (string, error) { return "", nil }))
	stores.Store(db.store, newMemoryStore())
	defer providers.Delete(db.provider)
	defer stores.Delete(db.store)

	registered := func(stage string) {
		if _, ok := providers.Load(db.provider); !ok {
			t.Errorf("token provider was released before native %s returned", stage)
		}
		if _, ok := stores.Load(db.store); !ok {
			t.Errorf("private store was released before native %s returned", stage)
		}
	}
	ffi.call = func(handle uintptr, method, args *byte, _ *uintptr) uintptr {
		want := fmt.Sprintf(`{"timeoutMs":%d}`, DefaultShutdownTimeout.Milliseconds())
		if m, a := goString(uintptr(unsafe.Pointer(method))), goString(uintptr(unsafe.Pointer(args))); handle != 1 || m != "close" || a != want {
			t.Errorf("draining close received handle %d, %s %s", handle, m, a)
		}
		registered("close")
		return 0
	}
	freed := false
	ffi.close = func(handle uintptr) {
		registered("free")
		freed = handle == 1
	}

	if err := db.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !freed {
		t.Error("shutdown did not free the handle")
	}
	if _, ok := providers.Load(db.provider); ok {
		t.Error("shutdown retained its token provider")
	}
	if _, ok := stores.Load(db.store); ok {
		t.Error("shutdown retained its private store")
	}
}
func TestDeviceListKeepsRemovalRequests(t *testing.T) {
	var devices []Device
	if err := json.Unmarshal([]byte(`[{"id":"a","status":"active","removalRequested":false},{"id":"b","status":"active","removalRequested":true}]`), &devices); err != nil {
		t.Fatal(err)
	}
	if devices[0].RemovalRequested || !devices[1].RemovalRequested {
		t.Fatalf("unexpected removal requests: %+v", devices)
	}
}

func TestKeyDeliveryNamesEachFailedSpaceAndItsReason(t *testing.T) {
	var result KeyDeliveryResult
	if err := json.Unmarshal([]byte(`{"delivered":2,"failed":1,"failures":[{"space":{"scopeId":"s","id":"p"},"reason":"database: refused"}]}`), &result); err != nil {
		t.Fatal(err)
	}
	want := KeyDeliveryResult{Delivered: 2, Failed: 1, Failures: []DeliveryFailure{{Space: DeliverySpace{ScopeID: "s", ID: "p"}, Reason: "database: refused"}}}
	if fmt.Sprint(result) != fmt.Sprint(want) {
		t.Fatalf("decoded %+v, want %+v", result, want)
	}
}

func TestWaitingWritesDecodeTheRuntimesNames(t *testing.T) {
	var writes []WaitingWrite
	if err := json.Unmarshal([]byte(`[{"id":"7-n","rows":[{"table":"notes","id":"a"}],"waitsFor":{"type":"space-key","space":{"scopeId":"s","id":"p","table":"projects"}}},{"id":"8-n","rows":[{"table":"notes","id":"a"}],"waitsFor":{"type":"earlier-write"}}]`), &writes); err != nil {
		t.Fatal(err)
	}
	rows := []WaitingRow{{Table: "notes", ID: "a"}}
	want := []WaitingWrite{
		{ID: "7-n", Rows: rows, WaitsFor: WaitingFor{Type: "space-key", Space: &DeliverySpace{ScopeID: "s", ID: "p"}}},
		{ID: "8-n", Rows: rows, WaitsFor: WaitingFor{Type: "earlier-write"}},
	}
	if !reflect.DeepEqual(writes, want) {
		t.Fatalf("decoded %+v, want %+v", writes, want)
	}
}

func TestMergeResolutionMetricsDecodeTheRuntimesNames(t *testing.T) {
	var metrics MergeResolutionMetrics
	if err := json.Unmarshal([]byte(`{"unresolved":2,"oldestUnresolvedMs":1500,"inFlight":1,"resolvedByWriter":3,"resolvedByWrite":4,"resolvedByFallback":5,"adopted":6,"retried":7,"refused":8}`), &metrics); err != nil {
		t.Fatal(err)
	}
	oldest := uint64(1500)
	want := MergeResolutionMetrics{Unresolved: 2, OldestUnresolvedMs: &oldest, InFlight: 1, ResolvedByWriter: 3, ResolvedByWrite: 4, ResolvedByFallback: 5, Adopted: 6, Retried: 7, Refused: 8}
	if metrics.OldestUnresolvedMs == nil || *metrics.OldestUnresolvedMs != oldest {
		t.Fatalf("decoded oldest %v, want %d", metrics.OldestUnresolvedMs, oldest)
	}
	metrics.OldestUnresolvedMs, want.OldestUnresolvedMs = nil, nil
	if metrics != want {
		t.Fatalf("decoded %+v, want %+v", metrics, want)
	}
	var none MergeResolutionMetrics
	if err := json.Unmarshal([]byte(`{"unresolved":0,"oldestUnresolvedMs":null,"inFlight":0,"resolvedByWriter":0,"resolvedByWrite":0,"resolvedByFallback":0,"adopted":0,"retried":0,"refused":0}`), &none); err != nil {
		t.Fatal(err)
	}
	if none.OldestUnresolvedMs != nil {
		t.Fatalf("no unresolved merge decoded an age: %d", *none.OldestUnresolvedMs)
	}
}
