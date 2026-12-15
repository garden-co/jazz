//go:build asof

// The as-of ops, built only when the installed jazz-go has historical reads (build/go.mjs).
package main

import (
	"context"
	"sort"

	jazz "github.com/garden-co/jazz/packages/jazz-go/v2"

	"example.com/lifecycle/jazzapp"
)

func updateTitle(ctx context.Context, db *jazz.DB, row, title string, global bool) error {
	var opts []jazz.WriteOption
	if global {
		opts = append(opts, jazz.WaitFor(jazz.WriteGlobal))
	}
	return db.Update(ctx, "notes", row, map[string]any{"title": title}, opts...)
}

func readAsOf(ctx context.Context, db *jazz.DB, at uint64) (any, error) {
	rows, answered, err := jazzapp.Notes.Query().AllAsOf(ctx, db, at)
	if err != nil {
		return nil, err
	}
	titles := []string{}
	for _, row := range rows {
		titles = append(titles, row.Title)
	}
	sort.Strings(titles)
	return map[string]any{"titles": titles, "asOf": answered}, nil
}
