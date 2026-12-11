package jazz

import "context"

// KeepID names what KeepOffline keeps. It is stable across restarts.
type KeepID int64

// Kept is one keep, as KeptOffline lists it.
type Kept struct {
	ID      KeepID   `json:"id"`
	Table   string   `json:"table"`
	Columns []string `json:"columns"`
}

// KeepOffline keeps the large columns (bytes or long strings) of every row
// q matches on this device: their whole values download now, and so do
// those of rows that join the query later and of new versions, while the
// app is online. The keep is saved, so it outlives a restart; keeping the
// same query and columns again returns the same KeepID. To keep one row,
// query it by id.
func KeepOffline[R any](ctx context.Context, db *DB, q *Query[R], columns ...string) (KeepID, error) {
	var out struct {
		ID KeepID `json:"id"`
	}
	err := db.call(ctx, "keepOffline", map[string]any{"query": q, "columns": columns}, &out)
	return out.ID, err
}

// ReleaseOffline stops keeping id. What was downloaded stays until its
// row changes; later reads download only what they need.
func (db *DB) ReleaseOffline(ctx context.Context, id KeepID) error {
	return db.call(ctx, "releaseOffline", map[string]any{"id": id}, nil)
}

// KeptProgress is how much of what id keeps is on this device, summed
// over the rows of its query; nil when id is not kept.
func (db *DB) KeptProgress(ctx context.Context, id KeepID) (*TransferProgress, error) {
	var p *TransferProgress
	err := db.call(ctx, "keptProgress", map[string]any{"id": id}, &p)
	return p, err
}

// KeptOffline lists what this device keeps offline.
func (db *DB) KeptOffline(ctx context.Context) ([]Kept, error) {
	var kept []Kept
	err := db.call(ctx, "keptOffline", map[string]any{}, &kept)
	return kept, err
}
