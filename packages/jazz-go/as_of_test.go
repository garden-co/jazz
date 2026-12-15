package jazz

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

type historicalShow struct {
	ID    string `json:"id"`
	Venue string `json:"venue"`
}

func TestReadsShowBeforeEdit(t *testing.T) {
	raw := os.Getenv("JAZZ_AS_OF_TEST_FIXTURE")
	if raw == "" {
		t.Skip("run with the jazz-ffi historical read fixture")
	}
	var fixture struct {
		App       string `json:"app"`
		AppID     string `json:"appId"`
		ServerURL string `json:"serverUrl"`
		DeviceKey string `json:"deviceKey"`
		ID        string `json:"id"`
		Before    uint64 `json:"before"`
	}
	if err := json.Unmarshal([]byte(raw), &fixture); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := Open(ctx, Config{
		App: fixture.App, AppID: fixture.AppID, ServerURL: fixture.ServerURL,
		Auth: DeviceKey(fixture.DeviceKey), Storage: StorageMemory,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	query := NewQuery[historicalShow]("shows").Where(NewColumn[historicalShow, string]("id").Eq(fixture.ID))
	rows, answered, err := query.AllAsOf(ctx, db, fixture.Before)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != fixture.ID || rows[0].Venue != "Main Hall" || answered != fixture.Before {
		t.Fatalf("read as of %d: %+v", answered, rows)
	}
	row, answered, err := query.OneAsOf(ctx, db, fixture.Before)
	if err != nil || row == nil || *row != rows[0] || answered != fixture.Before {
		t.Fatalf("read one as of %d: %+v, %v", answered, row, err)
	}
}

func TestHistoricalReadRefusesLocalTier(t *testing.T) {
	if _, err := libraryPath(); err != nil {
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := Open(ctx, Config{
		App: `{"format":1,"tables":{"shows":{"columns":{"venue":"string"}}}}`, Storage: StorageMemory,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, _, err = NewQuery[historicalShow]("shows").Tier(ReadLocal).AllAsOf(ctx, db, 0)
	if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "historical_read_requires_server") {
		t.Fatalf("local historical read: %v", err)
	}
}
