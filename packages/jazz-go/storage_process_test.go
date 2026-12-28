package jazz

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The first process of TestASecondProcessOnTheSameFolderIsRefused: which of
// storageApps it opens, and where.
const (
	firstProcessApp = "JAZZ_GO_TEST_FIRST_PROCESS_APP"
	firstProcessDir = "JAZZ_GO_TEST_FIRST_PROCESS_DIR"
)

// Not a test of its own: opens the app and writes, saying so on stdout
// after each write, until it is killed.
func TestFirstProcess(t *testing.T) {
	name := os.Getenv(firstProcessApp)
	if name == "" {
		t.Skip("run by TestASecondProcessOnTheSameFolderIsRefused")
	}
	for _, app := range storageApps {
		if app.name != name {
			continue
		}
		cfg := offlineConfig(t)
		app.as(t, &cfg)
		cfg.Storage, cfg.DataDir = "", os.Getenv(firstProcessDir)
		db, err := Open(storageContext(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		// Bounded, should the parent die without killing it.
		for i := 0; i < 3000; i++ {
			title := fmt.Sprintf("todo %d", i)
			addTodo(t, db, title)
			fmt.Println("wrote:" + title)
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// Two processes on one folder, such as two workers of a backend: the second
// is refused while the first goes on. Once the first is killed, without
// closing, the folder opens with every write it had made.
func TestASecondProcessOnTheSameFolderIsRefused(t *testing.T) {
	t.Parallel()
	for _, app := range storageApps {
		if app.name == "device account" {
			continue // its key is this process's own; the lock is the same
		}
		t.Run(app.name, func(t *testing.T) {
			t.Parallel()
			cfg := offlineConfig(t)
			app.as(t, &cfg)
			cfg.Storage = ""

			first := exec.Command(os.Args[0], "-test.run=^TestFirstProcess$", "-test.timeout=60s")
			temp := t.TempDir()
			first.Env = append(os.Environ(), firstProcessApp+"="+app.name, firstProcessDir+"="+cfg.DataDir,
				"TMPDIR="+temp, "TMP="+temp)
			first.Stderr = os.Stderr
			out, err := first.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := first.Start(); err != nil {
				t.Fatal(err)
			}
			killed := false
			kill := func() {
				if !killed {
					killed = true
					_ = first.Process.Kill()
				}
			}
			defer func() { kill(); _ = first.Wait() }()
			hung := time.AfterFunc(40*time.Second, func() { _ = first.Process.Kill() })
			defer hung.Stop()

			lines := bufio.NewScanner(out)
			var wrote []string
			// next reads the first process's output up to its next write.
			next := func() bool {
				for lines.Scan() {
					if title, ok := strings.CutPrefix(lines.Text(), "wrote:"); ok {
						wrote = append(wrote, title)
						return true
					}
					t.Logf("the first process: %s", lines.Text())
				}
				return false
			}
			if !next() {
				t.Fatal("the first process ended before it wrote")
			}
			for i := 0; i < 3; i++ {
				second, err := Open(storageContext(t), cfg)
				if err == nil {
					second.Close()
				}
				if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "one app at a time") {
					t.Fatalf("a second process's Open: %v, want ErrRefused that says why", err)
				}
				// More than its output can have held from before the refusal.
				for seen := time.Now().Add(300 * time.Millisecond); time.Now().Before(seen); {
					if !next() {
						t.Fatal("the first process ended once the second was refused")
					}
				}
			}
			own := cfg
			own.DataDir = filepath.Join(cfg.DataDir, "worker-2")
			second, err := Open(storageContext(t), own)
			if err != nil {
				t.Fatalf("a second process with its own folder: %v", err)
			}
			second.Close()

			kill()
			for next() {
			}
			_ = first.Wait()
			db, err := Open(storageContext(t), cfg)
			if err != nil {
				t.Fatalf("Open once the first process was killed: %v", err)
			}
			defer db.Close()
			stored := map[string]bool{}
			for _, title := range strings.Split(todoTitles(t, db), ",") {
				stored[title] = true
			}
			for _, title := range wrote {
				if !stored[title] {
					t.Errorf("%q was written before the kill and is gone", title)
				}
			}
			t.Logf("%d writes before the kill, %d stored", len(wrote), len(stored))
			addTodo(t, db, "after the kill")
		})
	}
}
