package jazz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// However little time is left, Shutdown says which writes are lost: those
// in memory that the server doesn't have.
func TestShutdownCountsLostWritesWithNoTimeLeft(t *testing.T) {
	t.Parallel()
	for _, left := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}},
		{"deadline passed", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}},
		{"0ms", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 0)
		}},
		{"under 1ms", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 900*time.Microsecond)
		}},
		{"20ms", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 20*time.Millisecond)
		}},
	} {
		for _, writes := range []int{0, 2} {
			for _, storage := range []Storage{StorageMemory, StoragePersistent} {
				name := left.name + "/no writes/" + string(storage)
				if writes > 0 {
					name = left.name + "/waiting writes/" + string(storage)
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					cfg := offlineConfig(t)
					cfg.Storage = storage
					key, err := GenerateDeviceKey()
					if err != nil {
						t.Fatal(err)
					}
					cfg.Auth = DeviceKey(key)
					opening, opened := context.WithTimeout(context.Background(), 60*time.Second)
					defer opened()
					db, err := Open(opening, cfg)
					if err != nil {
						t.Fatal(err)
					}
					for range writes {
						row := map[string]any{"title": "offline", "done": false}
						if _, err := Insert[map[string]any, map[string]any](opening, db, "todos", row); err != nil {
							t.Fatal(err)
						}
					}
					ctx, cancel := left.ctx()
					defer cancel()
					err = returnsWithin(t, "Shutdown", closeBudget, func() error { return db.Shutdown(ctx) })
					if writes == 0 || storage == StoragePersistent {
						if err != nil {
							t.Fatalf("Shutdown: %v, want nil", err)
						}
						return
					}
					var lost *Error
					if !errors.Is(err, ErrUnsynced) || !errors.As(err, &lost) || lost.Pending != writes {
						t.Fatalf("Shutdown: %v, want ErrUnsynced with %d pending", err, writes)
					}
				})
			}
		}
	}
}
