package jazz

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
)

// StreamChunk is how many bytes a streaming write sends per call.
const StreamChunk = 256 << 10

// InsertStreaming inserts row into table with its bytes column streamed
// from r, a chunk at a time, so a large file is never held in memory
// whole. The row appears whole once the upload finishes; if reading r
// fails, or ctx ends before r is read to its end, nothing is written.
// If ctx ends during finish, the write may still apply. The Write it
// returns follows the value's upload to the server.
func InsertStreaming[N, R any](ctx context.Context, q Querier, table string, row N, column string, r io.Reader, opts ...WriteOption) (R, *Write, error) {
	var out R
	encoded, err := encode(q, row)
	if err != nil {
		return out, nil, err
	}
	raw, w, err := upload(ctx, q, map[string]any{"table": table, "column": column, "kind": "insert", "row": encoded}, r, opts)
	if err != nil {
		return out, nil, err
	}
	err = decodeRow(q.computed(), table, raw, &out)
	return out, w, err
}

// UpdateStreaming replaces the bytes column of the row of table with id
// by what r holds, streamed a chunk at a time.
func UpdateStreaming(ctx context.Context, q Querier, table, id, column string, r io.Reader, opts ...WriteOption) (*Write, error) {
	_, w, err := upload(ctx, q, map[string]any{"table": table, "column": column, "kind": "update", "id": id}, r, opts)
	return w, err
}

// UpsertStreaming writes the row of table with id (inserting it with row's
// columns if there is none) with its bytes column streamed from r.
func UpsertStreaming[N any](ctx context.Context, q Querier, table, id string, row N, column string, r io.Reader, opts ...WriteOption) (*Write, error) {
	encoded, err := encode(q, row)
	if err != nil {
		return nil, err
	}
	_, w, err := upload(ctx, q, map[string]any{"table": table, "column": column, "kind": "upsert", "id": id, "row": encoded}, r, opts)
	return w, err
}

func upload(ctx context.Context, q Querier, begin map[string]any, r io.Reader, opts []WriteOption) (json.RawMessage, *Write, error) {
	if _, ok := q.(*Tx); ok {
		return nil, nil, &Error{Kind: KindNotSupported, Message: "streaming uploads don't run inside a transaction"}
	}
	var begun struct {
		Upload string `json:"upload"`
	}
	abortLate := func(text string, err error) {
		var late struct {
			Upload string `json:"upload"`
		}
		if err == nil && json.Unmarshal([]byte(text), &late) == nil && late.Upload != "" {
			_ = q.call(context.Background(), "uploadAbort", map[string]any{"upload": late.Upload}, nil)
		}
	}
	if err, _ := callOr(ctx, q, "uploadBegin", begin, &begun, abortLate); err != nil {
		return nil, nil, err
	}
	abort := func() {
		_ = q.call(context.WithoutCancel(ctx), "uploadAbort", map[string]any{"upload": begun.Upload}, nil)
	}
	buf := make([]byte, StreamChunk)
	for {
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			chunk := base64.StdEncoding.EncodeToString(buf[:n])
			if err := q.call(ctx, "uploadPush", map[string]any{"upload": begun.Upload, "bytes": chunk}, nil); err != nil {
				abort()
				return nil, nil, err
			}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			abort()
			return nil, nil, err
		}
	}
	// Nothing is written if ctx ends before the stream is complete.
	if err := ctx.Err(); err != nil {
		abort()
		return nil, nil, err
	}
	var finished struct {
		Row         json.RawMessage `json:"row"`
		Transaction *string         `json:"transaction"`
	}
	// Finish may fail before it takes ownership of the upload. If ctx
	// ends while finish is running, its eventual answer owns cleanup:
	// aborting before that answer could race a commit that may still apply.
	err, handedOff := callOr(ctx, q, "uploadFinish", withOptions(map[string]any{"upload": begun.Upload, "handle": true}, opts), &finished, func(_ string, err error) {
		if err != nil {
			abort()
		}
	})
	if err != nil && !handedOff {
		abort()
	}
	if err != nil {
		return nil, nil, err
	}
	w := &Write{}
	w.db, _ = q.(*DB)
	if finished.Transaction != nil {
		w.Transaction = *finished.Transaction
	}
	return finished.Row, w, nil
}

// ReadBytes is the bytes column of the row of table with id, as a reader.
func ReadBytes(ctx context.Context, q Querier, table, id, column string) (io.ReadCloser, error) {
	var row map[string]json.RawMessage
	query := map[string]any{
		"table":  table,
		"where":  []map[string]any{{"column": "id", "op": "eq", "value": id}},
		"select": []string{column},
	}
	if err := q.call(ctx, "one", map[string]any{"query": query}, &row); err != nil {
		return nil, err
	}
	if row == nil {
		return nil, &Error{Kind: KindRefused, Table: table, Message: table + " has no row " + id}
	}
	var content []byte
	if err := json.Unmarshal(row[column], &content); err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(content)), nil
}

// Upsert writes row (an insert struct) as the row of table with id:
// inserted if there is none, updated if there is. It returns the row.
func Upsert[N, R any](ctx context.Context, q Querier, table, id string, row N, opts ...WriteOption) (R, error) {
	var out R
	encoded, err := encode(q, row)
	if err != nil {
		return out, err
	}
	var raw json.RawMessage
	if err := q.call(ctx, "upsert", withOptions(map[string]any{"table": table, "id": id, "row": encoded}, opts), &raw); err != nil {
		return out, err
	}
	err = decodeRow(q.computed(), table, raw, &out)
	return out, err
}

// Restore brings back the deleted row of table with id (with patch's
// fields set, if patch isn't nil), and returns it.
func Restore[R any](ctx context.Context, q Querier, table, id string, patch any) (R, error) {
	var out R
	args := map[string]any{"table": table, "id": id}
	if patch != nil {
		encoded, err := encode(q, patch)
		if err != nil {
			return out, err
		}
		args["patch"] = encoded
	}
	var raw json.RawMessage
	if err := q.call(ctx, "restore", args, &raw); err != nil {
		return out, err
	}
	err := decodeRow(q.computed(), table, raw, &out)
	return out, err
}

// ReadBytesRange is bytes [from, to) of the bytes column of the row of
// table with id (clamped to its end): a page of a large file.
func ReadBytesRange(ctx context.Context, q Querier, table, id, column string, from, to int64) ([]byte, error) {
	var row map[string]json.RawMessage
	query := map[string]any{
		"table":  table,
		"where":  []map[string]any{{"column": "id", "op": "eq", "value": id}},
		"select": []any{map[string]any{"column": column, "from": from, "to": to, "units": "bytes"}},
	}
	if err := q.call(ctx, "one", map[string]any{"query": query}, &row); err != nil {
		return nil, err
	}
	if row == nil {
		return nil, &Error{Kind: KindRefused, Table: table, Message: table + " has no row " + id}
	}
	var content []byte
	err := json.Unmarshal(row[column], &content)
	return content, err
}

// OpenBytes reads the bytes column of the row of table with id a page at
// a time (StreamChunk bytes per read from Jazz), for files too large to
// hold in memory.
func OpenBytes(ctx context.Context, q Querier, table, id, column string) io.ReadCloser {
	return &pageReader{ctx: ctx, q: q, table: table, id: id, column: column}
}

type pageReader struct {
	ctx               context.Context
	q                 Querier
	table, id, column string
	at                int64
	page              []byte
	done              bool
}

func (r *pageReader) Read(p []byte) (int, error) {
	if len(r.page) == 0 {
		if r.done {
			return 0, io.EOF
		}
		page, err := ReadBytesRange(r.ctx, r.q, r.table, r.id, r.column, r.at, r.at+StreamChunk)
		if err != nil {
			return 0, err
		}
		r.at += int64(len(page))
		r.page = page
		if len(page) < StreamChunk {
			r.done = true
		}
		if len(page) == 0 {
			return 0, io.EOF
		}
	}
	n := copy(p, r.page)
	r.page = r.page[n:]
	return n, nil
}

func (r *pageReader) Close() error { return nil }

// callOr is q's call, handing a result ctx's end returned from to
// abandoned and reporting whether it did so (see DB.callOrHandedOff).
func callOr(ctx context.Context, q Querier, method string, args map[string]any, out any, abandoned func(string, error)) (error, bool) {
	if db, ok := q.(*DB); ok {
		return db.callOrHandedOff(ctx, method, args, out, abandoned)
	}
	return q.call(ctx, method, args, out), false
}
