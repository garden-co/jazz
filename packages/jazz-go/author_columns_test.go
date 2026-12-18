package jazz

import (
	"context"
	"errors"
	"testing"
	"time"
)

type authoredRow struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Rows filter and sort by the account that wrote them. Here one account
// wrote every row (a device account, offline); the core's own tests
// cover rows from several.
func TestQueriesFilterAndSortByTheAccountThatWroteARow(t *testing.T) {
	db, _ := openOffline(t)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, name := range []string{"a", "b"} {
		if _, err := Insert[map[string]any, authoredRow](ctx, db, "projects", map[string]any{"name": name}); err != nil {
			t.Fatal(err)
		}
	}
	account, err := db.Account(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if account == "" {
		t.Fatal("no account to have written the rows")
	}
	const other = "00000000-0000-0000-0000-000000000000"
	name := Column[authoredRow, string]{name: "name"}
	names := func(conds ...Cond[authoredRow]) []string {
		t.Helper()
		rows, err := NewQuery[authoredRow]("projects").Tier(ReadLocal).Where(conds...).OrderBy(name.Asc()).All(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		out := []string{}
		for _, r := range rows {
			out = append(out, r.Name)
		}
		return out
	}
	for _, c := range []struct {
		label string
		cond  Cond[authoredRow]
		want  int
	}{
		{"created by the account", CreatedByAccount[authoredRow]().Eq(account), 2},
		{"updated by the account", UpdatedByAccount[authoredRow]().Eq(account), 2},
		{"created by another", CreatedByAccount[authoredRow]().Eq(other), 0},
		{"not created by the account", CreatedByAccount[authoredRow]().Ne(account), 0},
		{"created by either", CreatedByAccount[authoredRow]().In(other, account), 2},
		{"created by none", CreatedByAccount[authoredRow]().In(), 0},
		{"no author", CreatedByAccount[authoredRow]().IsNull(), 0},
		{"an author", UpdatedByAccount[authoredRow]().IsNotNull(), 2},
	} {
		if got := names(c.cond); len(got) != c.want {
			t.Errorf("%s: %v, want %d rows", c.label, got, c.want)
		}
	}
	rows, err := NewQuery[authoredRow]("projects").Tier(ReadLocal).OrderBy(CreatedByAccount[authoredRow]().Asc(), name.Desc()).All(ctx, db)
	if err != nil {
		t.Fatalf("ordering by the account: %v", err)
	}
	if len(rows) != 2 || rows[0].Name != "b" || rows[1].Name != "a" {
		t.Errorf("ordered by account, then name descending: %+v", rows)
	}
	// A whole author doesn't filter: name its account.
	_, err = NewQuery[authoredRow]("projects").Tier(ReadLocal).Where(Column[authoredRow, string]{name: "$createdBy"}.Eq(account)).All(ctx, db)
	if !errors.Is(err, ErrNotSupported) {
		t.Errorf("filtering by a whole author: %v, want ErrNotSupported", err)
	}
}
