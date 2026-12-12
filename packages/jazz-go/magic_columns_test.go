package jazz

import (
	"context"
	"testing"
	"time"
)

type magicRow struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func TestSelectReadsWhenAndByWhomARowWasWritten(t *testing.T) {
	if err := loadFFI(); err != nil {
		t.Skipf("no libjazz_ffi: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := Open(ctx, Config{App: filesApp, Storage: StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	before := Timestamp(time.Now().UnixMilli())
	for _, name := range []string{"a", "b"} {
		row := map[string]any{"name": name, "content": []byte("x")}
		if _, err := Insert[map[string]any, map[string]any](ctx, db, "files", row); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	type written struct {
		ID        string    `json:"id"`
		Name      string    `json:"name"`
		CreatedAt Timestamp `json:"$createdAt"`
		UpdatedAt Timestamp `json:"$updatedAt"`
		CreatedBy RowAuthor `json:"$createdBy"`
		UpdatedBy RowAuthor `json:"$updatedBy"`
	}
	q := NewQuery[magicRow]("files").OrderBy(CreatedAt[magicRow]().Desc())
	rows, err := Select[written](q, Named[magicRow](Column[magicRow, string]{name: "name"}),
		CreatedAt[magicRow](), UpdatedAt[magicRow](), CreatedBy[magicRow](), UpdatedBy[magicRow]()).All(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Name != "b" || rows[1].Name != "a" {
		t.Fatalf("ordered by $createdAt desc: %+v", rows)
	}
	for _, r := range rows {
		if r.CreatedAt+5000 < before || r.UpdatedAt < r.CreatedAt {
			t.Errorf("%s: created %d, updated %d, before %d", r.Name, r.CreatedAt, r.UpdatedAt, before)
		}
		if r.CreatedBy.Account == "" || r.CreatedBy.Identity.Issuer == "" || r.CreatedBy.Identity.Subject == "" {
			t.Errorf("%s: author %+v", r.Name, r.CreatedBy)
		}
		if r.UpdatedBy != r.CreatedBy {
			t.Errorf("%s: updated by %+v, created by %+v", r.Name, r.UpdatedBy, r.CreatedBy)
		}
	}
	// Filtering by when still works.
	if got, err := NewQuery[magicRow]("files").Where(CreatedAt[magicRow]().Gte(rows[0].CreatedAt)).All(ctx, db); err != nil || len(got) != 1 {
		t.Fatalf("where $createdAt >= the newest: %d rows, %v", len(got), err)
	}
}
