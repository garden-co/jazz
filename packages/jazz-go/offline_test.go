package jazz

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestKeepOffline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := Open(ctx, Config{App: filesApp, Storage: StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	content := bytes.Repeat([]byte("0123456789abcdef"), (3*StreamChunk)/16)
	row, _, err := InsertStreaming[map[string]any, fileRow](ctx, db, "files", map[string]any{"name": "big.bin"}, "content", bytes.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	q := NewQuery[fileRow]("files").Where(NewColumn[fileRow, string]("id").Eq(row.ID))
	id, err := KeepOffline(ctx, db, q, "content")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := KeepOffline(ctx, db, q, "content"); err != nil || again != id {
		t.Fatalf("keeping again: %v, %v (want %v)", again, err, id)
	}
	kept, err := db.KeptOffline(ctx)
	if err != nil || len(kept) != 1 || kept[0].ID != id || kept[0].Table != "files" {
		t.Fatalf("kept: %+v, %v", kept, err)
	}
	// Written here, so it is all on this device already.
	p, err := db.KeptProgress(ctx, id)
	if err != nil || p == nil || p.State != TransferDone || p.DoneBytes != uint64(len(content)) || p.TotalBytes != p.DoneBytes {
		t.Fatalf("progress: %+v, %v", p, err)
	}
	if err := db.ReleaseOffline(ctx, id); err != nil {
		t.Fatal(err)
	}
	if p, err := db.KeptProgress(ctx, id); err != nil || p != nil {
		t.Fatalf("after release: %+v, %v", p, err)
	}
	if _, err := KeepOffline(ctx, db, NewQuery[fileRow]("files"), "nope"); err == nil {
		t.Fatal("kept a column that does not exist")
	}
}
