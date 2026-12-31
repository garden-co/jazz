package jazz

import (
	"context"
	"encoding/json"
	"testing"
	"unsafe"
)

// OpenSession tells the core whether to link a guest only when the app set
// LinkGuest, on or off: the default (on) is the core's.
//
// A unit test, not one through a server: only the config shows that an unset
// LinkGuest is left to the core.
func TestOpenSessionSendsLinkGuestAsSet(t *testing.T) {
	if err := loadFFI(); err != nil {
		t.Skipf("no libjazz_ffi: %v", err)
	}
	real := ffi.sessionOpen
	t.Cleanup(func() { ffi.sessionOpen = real })
	on, off := true, false
	for _, test := range []struct {
		name string
		set  *bool
		want any
	}{{"default", nil, nil}, {"on", &on, true}, {"off", &off, false}} {
		t.Run(test.name, func(t *testing.T) {
			var sent map[string]any
			ffi.sessionOpen = func(config *byte, _, _ uintptr, _ *uintptr) uintptr {
				if err := json.Unmarshal([]byte(goString(uintptr(unsafe.Pointer(config)))), &sent); err != nil {
					t.Error(err)
				}
				return 0 // opens nothing
			}
			if s, err := OpenSession(context.Background(), Config{}, SessionOptions{LinkGuest: test.set}); err == nil {
				s.Close()
				t.Fatal("a session opened without a handle")
			}
			got, isSent := sent["linkGuest"]
			if sent == nil || isSent != (test.want != nil) || got != test.want {
				t.Errorf("linkGuest: sent %t, %v; want %v in %v", isSent, got, test.want, sent)
			}
		})
	}
}
