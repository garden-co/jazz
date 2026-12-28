package jazz

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// storageCases are what Storage and DataDir can be together, and whether
// the app's data is then on disk. Persistent without a DataDir is refused.
var storageCases = []struct {
	name    string
	storage Storage
	dataDir bool
	onDisk  bool
	refused bool
}{
	{name: "unset with a DataDir", dataDir: true, onDisk: true},
	{name: "unset without a DataDir"},
	{name: "memory with a DataDir", storage: StorageMemory, dataDir: true},
	{name: "memory without a DataDir", storage: StorageMemory},
	{name: "persistent with a DataDir", storage: StoragePersistent, dataDir: true, onDisk: true},
	{name: "persistent without a DataDir", storage: StoragePersistent, refused: true},
}

type storedTodo struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

func storageContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func addTodo(t *testing.T, db *DB, title string) {
	t.Helper()
	row := map[string]any{"title": title, "done": false}
	if _, err := Insert[map[string]any, map[string]any](storageContext(t), db, "todos", row); err != nil {
		t.Fatalf("inserting offline: %v", err)
	}
}

// todoTitles is every todo in db's own store.
func todoTitles(t *testing.T, db *DB) string {
	t.Helper()
	rows, err := NewQuery[storedTodo]("todos").Tier(ReadLocal).All(storageContext(t), db)
	if err != nil {
		t.Fatalf("reading the store: %v", err)
	}
	titles := make([]string, len(rows))
	for i, row := range rows {
		titles[i] = row.Title
	}
	return strings.Join(titles, ",")
}

// filesIn is every file below dir, by path, with its content.
func filesIn(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		files[path], err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// backendOffline is a main backend that trusts a backend client, but can't
// sync.
func backendOffline(t *testing.T) string {
	t.Helper()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/backend/admit") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(func() { go backend.Close() })
	return backend.URL + "/jazz"
}

// storageApps are the kinds of app Open opens, each made of an offline cfg.
var storageApps = []struct {
	name string
	as   func(t *testing.T, cfg *Config)
}{
	{"no user", func(_ *testing.T, cfg *Config) { cfg.ServerURL = "" }},
	{"device account", func(t *testing.T, cfg *Config) {
		key, err := GenerateDeviceKey()
		if err != nil {
			t.Fatal(err)
		}
		cfg.Auth = DeviceKey(key)
	}},
	{"backend client", func(t *testing.T, cfg *Config) {
		permissions, err := os.ReadFile("../../examples/docs/todo-client-go/jazz.permissions.json")
		if err != nil {
			t.Fatal(err)
		}
		cfg.ServerURL, cfg.Permissions = backendOffline(t), string(permissions)
		cfg.Auth = Credential(func(context.Context, TokenReason) (string, error) { return "machine", nil })
	}},
}

func TestStorageDecidesWhatAReopenedAppHas(t *testing.T) {
	t.Parallel()
	for _, app := range storageApps {
		for _, c := range storageCases {
			t.Run(app.name+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				cfg := offlineConfig(t)
				app.as(t, &cfg)
				dir := cfg.DataDir
				cfg.Storage = c.storage
				if !c.dataDir {
					cfg.DataDir = ""
				}
				db, err := Open(storageContext(t), cfg)
				if c.refused {
					if !errors.Is(err, ErrRefused) {
						t.Fatalf("Open: %v, want ErrRefused", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				addTodo(t, db, "written offline")
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				if files := filesIn(t, dir); (len(files) > 0) != c.onDisk {
					t.Errorf("%d files in the folder, on disk: %v", len(files), c.onDisk)
				}

				if db, err = Open(storageContext(t), cfg); err != nil {
					t.Fatalf("reopening: %v", err)
				}
				defer db.Close()
				want := ""
				if c.onDisk {
					want = "written offline"
				}
				if got := todoTitles(t, db); got != want {
					t.Errorf("after reopening: %q, want %q", got, want)
				}
			})
		}
	}
}

// A store on disk belongs to an app id. Without one, only an app in memory
// opens, and it never stands in for the disk.
func TestADataDirWithoutAnAppIDIsRefused(t *testing.T) {
	t.Parallel()
	cfg := offlineConfig(t)
	cfg.AppID, cfg.ServerURL = "", ""
	for _, storage := range []Storage{"", StoragePersistent} {
		cfg.Storage = storage
		db, err := Open(storageContext(t), cfg)
		if err == nil {
			db.Close()
		}
		if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "appId") {
			t.Errorf("Storage %q: Open: %v, want ErrRefused that names the appId", storage, err)
		}
	}
	cfg.Storage = StorageMemory
	db, err := Open(storageContext(t), cfg)
	if err != nil {
		t.Fatalf("Open in memory: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if files := filesIn(t, cfg.DataDir); len(files) > 0 {
		t.Errorf("%d files in the folder", len(files))
	}
}

// An app that once ran with StoragePersistent finds that store again when it
// sets only DataDir, with the writes the server never got.
func TestADataDirOpensTheStoreOfAnEarlierRun(t *testing.T) {
	t.Parallel()
	for _, app := range storageApps {
		t.Run(app.name, func(t *testing.T) {
			t.Parallel()
			cfg := offlineConfig(t)
			app.as(t, &cfg)
			for _, run := range []struct {
				storage     Storage
				finds, adds string
			}{
				{StoragePersistent, "", "from the earlier run"},
				{StorageMemory, "", "in memory"},
				{"", "from the earlier run", ""},
			} {
				cfg.Storage = run.storage
				db, err := Open(storageContext(t), cfg)
				if err != nil {
					t.Fatalf("Storage %q: %v", run.storage, err)
				}
				if got := todoTitles(t, db); got != run.finds {
					t.Errorf("Storage %q: %q, want %q", run.storage, got, run.finds)
				}
				// A write found again still waits for the server.
				if sync, err := db.SyncStatus(storageContext(t)); cfg.ServerURL != "" && (err != nil || (sync.PendingUploads > 0) != (run.finds != "")) {
					t.Errorf("Storage %q: %+v, %v, want writes pending: %v", run.storage, sync, err, run.finds != "")
				}
				if run.adds != "" {
					addTodo(t, db, run.adds)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// openDeviceSession is a session on this device's account, and its DB.
func openDeviceSession(t *testing.T, cfg Config) (*Session, *DB, string) {
	t.Helper()
	ctx := storageContext(t)
	session, err := OpenSession(ctx, cfg, SessionOptions{Start: StartWithDevice})
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}
	for {
		db, err := session.DB(ctx)
		if err == nil {
			account, err := db.Account(ctx)
			if err != nil || account == "" {
				t.Fatalf("the session's account: %q, %v", account, err)
			}
			return session, db, account
		}
		if !errors.Is(err, ErrNoUser) {
			t.Fatalf("the session's DB: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func closeSession(t *testing.T, session *Session, db *DB) {
	t.Helper()
	if err := errors.Join(db.Close(), session.Close()); err != nil {
		t.Fatalf("closing the session: %v", err)
	}
}

func TestStorageDecidesWhetherASessionKeepsItsAccount(t *testing.T) {
	t.Parallel()
	for _, c := range storageCases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cfg := offlineConfig(t)
			dir := cfg.DataDir
			cfg.Storage = c.storage
			if !c.dataDir {
				cfg.DataDir = ""
			}
			if c.refused {
				_, err := OpenSession(storageContext(t), cfg, SessionOptions{Start: StartWithDevice})
				if !errors.Is(err, ErrRefused) {
					t.Fatalf("OpenSession: %v, want ErrRefused", err)
				}
				return
			}
			session, db, account := openDeviceSession(t, cfg)
			addTodo(t, db, "written offline")
			closeSession(t, session, db)
			if files := filesIn(t, dir); (len(files) > 0) != c.onDisk {
				t.Errorf("%d files in the folder, on disk: %v", len(files), c.onDisk)
			}

			session, db, reopened := openDeviceSession(t, cfg)
			defer closeSession(t, session, db)
			if (reopened == account) != c.onDisk {
				t.Errorf("account %s, then %s, on disk: %v", account, reopened, c.onDisk)
			}
			want := ""
			if c.onDisk {
				want = "written offline"
			}
			if got := todoTitles(t, db); got != want {
				t.Errorf("after reopening: %q, want %q", got, want)
			}
		})
	}
}

// An app that set only a DataDir, before that kept anything there, may have
// its key files in it, one under the name a Session uses.
func TestAFolderWithOnlyKeyFilesKeepsThem(t *testing.T) {
	t.Parallel()
	cfg := offlineConfig(t)
	for _, name := range []string{"device-key", "device.key", "keys/backup.pem"} {
		key, err := GenerateDeviceKey()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(cfg.DataDir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(key), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	before := filesIn(t, cfg.DataDir)
	kept := func(after string) {
		t.Helper()
		now := filesIn(t, cfg.DataDir)
		for path, content := range before {
			if !bytes.Equal(now[path], content) {
				t.Errorf("%s changed %s", after, path)
			}
		}
	}
	cfg.Storage = ""

	alone := cfg
	alone.ServerURL = ""
	db, err := Open(storageContext(t), alone)
	if err != nil {
		t.Fatalf("Open without a user: %v", err)
	}
	addTodo(t, db, "no one's")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	kept("Open without a user")

	user := cfg
	user.Auth = DeviceAccount(FileStore(filepath.Join(cfg.DataDir, "device-key")))
	if db, err = Open(storageContext(t), user); err != nil {
		t.Fatalf("Open with the kept key: %v", err)
	}
	addTodo(t, db, "the user's")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	kept("Open with the kept key")

	session, db, account := openDeviceSession(t, cfg)
	closeSession(t, session, db)
	kept("OpenSession")

	// The session signed in with the key it found, not a new one.
	same := cfg
	same.Auth = DeviceKey(string(before[filepath.Join(cfg.DataDir, "device.key")]))
	if db, err = Open(storageContext(t), same); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got, err := db.Account(storageContext(t)); err != nil || got != account {
		t.Errorf("the kept device.key is account %s, the session's %s (%v)", got, account, err)
	}
}

// Two apps on one folder, such as two workers of a backend: the second is
// told, and the first goes on.
func TestASecondAppOnTheSameFolderIsRefused(t *testing.T) {
	t.Parallel()
	for _, app := range storageApps {
		t.Run(app.name, func(t *testing.T) {
			t.Parallel()
			cfg := offlineConfig(t)
			app.as(t, &cfg)
			cfg.Storage = ""
			first, err := Open(storageContext(t), cfg)
			if err != nil {
				t.Fatal(err)
			}
			second, err := Open(storageContext(t), cfg)
			if err == nil {
				second.Close()
			}
			if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "one app at a time") {
				t.Errorf("a second Open: %v, want ErrRefused that says why", err)
			}
			for name, change := range map[string]func(*Config){
				"in memory":       func(c *Config) { c.Storage = StorageMemory },
				"with its folder": func(c *Config) { c.DataDir = filepath.Join(cfg.DataDir, "worker-2") },
			} {
				other := cfg
				change(&other)
				if second, err = Open(storageContext(t), other); err != nil {
					t.Errorf("a second Open %s: %v", name, err)
				} else {
					second.Close()
				}
			}
			addTodo(t, first, "still open")
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			if second, err = Open(storageContext(t), cfg); err != nil {
				t.Fatalf("Open once the first is closed: %v", err)
			}
			defer second.Close()
			if got := todoTitles(t, second); got != "still open" {
				t.Errorf("the first app's write: %q", got)
			}
		})
	}
}

// OpenSession itself returns no error then: the session's snapshot says it.
func TestASecondSessionOnTheSameStoreSaysSo(t *testing.T) {
	t.Parallel()
	cfg := offlineConfig(t)
	cfg.Storage = ""
	first, db, _ := openDeviceSession(t, cfg)
	defer closeSession(t, first, db)

	second, err := OpenSession(storageContext(t), cfg, SessionOptions{Start: StartWithDevice})
	if err != nil {
		t.Fatalf("a second OpenSession: %v", err)
	}
	defer second.Close()
	snap, err := second.Snapshot(storageContext(t))
	if err != nil || snap.Status != SessionFailed || snap.Error == nil || snap.Error.Kind != "storeHeld" {
		t.Errorf("the second session: %+v, %v, want the error storeHeld", snap, err)
	}
	if db, err := second.DB(storageContext(t)); !errors.Is(err, ErrNoUser) {
		if err == nil {
			db.Close()
		}
		t.Errorf("the second session's DB: %v, want ErrNoUser", err)
	}
}

// A folder that can't be used is an error, never a fall back to memory.
func TestADataDirThatCannotBeWrittenIsAnError(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("not a folder"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirs := map[string]string{"a file": file, "below a file": filepath.Join(file, "data")}
	// root may write anywhere, and Windows has no such modes.
	if os.Geteuid() > 0 {
		readOnly := t.TempDir()
		if err := os.Chmod(readOnly, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) })
		dirs["read-only"], dirs["below a read-only folder"] = readOnly, filepath.Join(readOnly, "data")
	}
	for name, dir := range dirs {
		cfg := offlineConfig(t)
		cfg.Storage, cfg.DataDir = "", dir

		alone := cfg
		alone.ServerURL = ""
		db, err := Open(storageContext(t), alone)
		if err == nil {
			db.Close()
		}
		if !errors.Is(err, ErrIO) {
			t.Errorf("%s: Open without a user: %v, want ErrIO", name, err)
		}

		user := cfg
		key, err := GenerateDeviceKey()
		if err != nil {
			t.Fatal(err)
		}
		user.Auth = DeviceKey(key)
		if db, err = Open(storageContext(t), user); err == nil {
			db.Close()
		}
		if !errors.Is(err, ErrIO) {
			t.Errorf("%s: Open with a device account: %v, want ErrIO", name, err)
		}

		// A session opens and says what failed: it has no user, and so no DB.
		session, err := OpenSession(storageContext(t), cfg, SessionOptions{Start: StartWithDevice})
		if err != nil {
			t.Fatalf("%s: OpenSession: %v", name, err)
		}
		snap, err := session.Snapshot(storageContext(t))
		if err != nil || snap.Status != SessionFailed || snap.User != nil || snap.Error == nil ||
			!strings.Contains(snap.Error.Message, dir) {
			t.Errorf("%s: the session: %+v, %v, want an error that names the folder", name, snap, err)
		}
		if db, err := session.DB(storageContext(t)); err == nil {
			db.Close()
			t.Errorf("%s: the failed session has a DB", name)
		} else {
			t.Logf("%s: the session's DB: %v", name, err)
		}
		session.Close()
	}
	if content, err := os.ReadFile(file); err != nil || string(content) != "not a folder" {
		t.Errorf("the file is now %q, %v", content, err)
	}
}
