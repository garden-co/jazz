package jazz

import (
	"context"
	"encoding/json"
)

// TransferState is how far a transfer has got, coarsely: "staging",
// "waiting", "transferring", "done" or "failed".
type TransferState string

const (
	TransferStaging      TransferState = "staging"
	TransferWaiting      TransferState = "waiting"
	TransferTransferring TransferState = "transferring"
	TransferDone         TransferState = "done"
	TransferFailed       TransferState = "failed"
)

// TransferProgress is how many of a large value's bytes have moved.
type TransferProgress struct {
	TotalBytes uint64        `json:"totalBytes"`
	DoneBytes  uint64        `json:"doneBytes"`
	State      TransferState `json:"state"`
}

// Transfer is one commit's upload of large values.
type Transfer struct {
	// Transaction is the commit's id, as MutationError names it.
	Transaction string `json:"transaction"`
	TransferProgress
}

// Transfers is every upload of large values under way, and the few that
// finished last, oldest first. On a DB ForUser returned it is
// ErrNotSupported: the uploads are every user's.
func (db *DB) Transfers(ctx context.Context) ([]Transfer, error) {
	var t []Transfer
	err := db.call(ctx, "transfers", map[string]any{}, &t)
	return t, err
}

// OnTransfers is the uploads whose progress changed, as they change (each
// change of state at once, progress within a state at most every 100 ms),
// until ctx is done.
func (db *DB) OnTransfers(ctx context.Context) (<-chan []Transfer, error) {
	return watch(ctx, db, "transfers", func(e event) ([]Transfer, bool) {
		var t []Transfer
		if e.kind == "error" || json.Unmarshal([]byte(e.json), &t) != nil {
			return t, true
		}
		return t, false
	})
}

// DownloadProgress is how much of the large value in column of the row of
// table with id this app holds, or nil for a value held inline.
func (db *DB) DownloadProgress(ctx context.Context, table, id, column string) (*TransferProgress, error) {
	var p *TransferProgress
	err := db.call(ctx, "downloadProgress", map[string]any{"table": table, "id": id, "column": column}, &p)
	return p, err
}
