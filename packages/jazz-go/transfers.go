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

// TransferDirection is what a Transfer moves: "upload" or "download".
type TransferDirection string

const (
	TransferUpload   TransferDirection = "upload"
	TransferDownload TransferDirection = "download"
)

// Transfer is one commit's upload of large values, or the download of a
// value OnDownloadProgress follows.
type Transfer struct {
	Direction TransferDirection `json:"direction"`
	// Transaction is an upload's commit id, as MutationError names it.
	Transaction string `json:"transaction,omitempty"`
	// Table, ID and Column name a download's value.
	Table  string `json:"table,omitempty"`
	ID     string `json:"id,omitempty"`
	Column string `json:"column,omitempty"`
	TransferProgress
}

// Transfers is every upload of large values under way, and the few that
// finished last, oldest first, then the downloads OnDownloadProgress
// follows. On a DB ForUser returned it is ErrNotSupported: the uploads are
// every user's.
func (db *DB) Transfers(ctx context.Context) ([]Transfer, error) {
	var t []Transfer
	err := db.call(ctx, "transfers", map[string]any{}, &t)
	return t, err
}

// OnTransfers is the transfers whose progress changed, as they change (each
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

// OnDownloadProgress follows the download of the large value in column of
// the row of table with id: how much of it this app holds, where it starts
// first, then as its chunks land (each change of state at once, progress
// within a state at most every 100 ms), until ctx is done. While followed,
// the value is in Transfers. For a value held inline it sends nothing and
// closes. Following fetches nothing: reading the value does.
func (db *DB) OnDownloadProgress(ctx context.Context, table, id, column string) (<-chan TransferProgress, error) {
	ctx, cancel := context.WithCancel(ctx)
	changes, err := db.OnTransfers(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	var watch *uint64
	err = db.call(ctx, "watchDownload", map[string]any{"table": table, "id": id, "column": column}, &watch)
	if err != nil {
		cancel()
		return nil, err
	}
	out := make(chan TransferProgress, 16)
	if watch == nil {
		cancel()
		close(out)
		return out, nil
	}
	go func() {
		defer close(out)
		defer func() {
			_ = db.call(context.Background(), "unwatchDownload", map[string]any{"watch": *watch}, nil)
		}()
		defer cancel()
		for transfers := range changes {
			for _, t := range transfers {
				if t.Direction != TransferDownload || t.Table != table || t.ID != id || t.Column != column {
					continue
				}
				select {
				case out <- t.TransferProgress:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

// Write is a finished streaming write, for following its value's upload
// to the server (as TS's write handle).
type Write struct {
	// Transaction is the write's id, as Transfer and MutationError name
	// it; empty when it wrote nothing.
	Transaction string
	db          *DB
}

// Progress is how far the write's upload has got, or nil for a write
// without large values (a value held inline), or one finished long enough
// ago to be forgotten (the last 64 finished are kept).
func (w *Write) Progress(ctx context.Context) (*TransferProgress, error) {
	if w == nil || w.Transaction == "" || w.db == nil {
		return nil, nil
	}
	var p *TransferProgress
	err := w.db.call(ctx, "transferProgress", map[string]any{"transaction": w.Transaction}, &p)
	return p, err
}

// OnProgress is the write's upload progress, the current one first, then
// each change, until it is done or failed or ctx is done. A write without
// large values sends nothing and closes.
func (w *Write) OnProgress(ctx context.Context) (<-chan TransferProgress, error) {
	out := make(chan TransferProgress, 16)
	if w == nil || w.Transaction == "" || w.db == nil {
		close(out)
		return out, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	changes, err := w.db.OnTransfers(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	current, err := w.Progress(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	go func() {
		defer cancel()
		defer close(out)
		finished := func(p TransferProgress) bool {
			return p.State == TransferDone || p.State == TransferFailed
		}
		if current == nil {
			return
		}
		select {
		case out <- *current:
		case <-ctx.Done():
			return
		}
		if finished(*current) {
			return
		}
		for transfers := range changes {
			for _, t := range transfers {
				if t.Direction != TransferUpload || t.Transaction != w.Transaction {
					continue
				}
				select {
				case out <- t.TransferProgress:
				case <-ctx.Done():
					return
				}
				if finished(t.TransferProgress) {
					return
				}
			}
		}
	}()
	return out, nil
}
