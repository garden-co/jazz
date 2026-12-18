package main

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jazz "github.com/garden-co/jazz/packages/jazz-go/v2"

	"github.com/garden-co/jazz/examples/stage-plan/apps/go-cli/jazzapp"
)

func openSession(t *testing.T, ctx context.Context, srv server, auth jazz.Auth, opts jazz.SessionOptions) *jazz.Session {
	t.Helper()
	s, err := jazz.OpenSession(ctx, jazz.Config{
		App: jazzapp.App, AppID: srv.appID, ServerURL: srv.url,
		Storage: jazz.StoragePersistent, DataDir: t.TempDir(), Auth: auth,
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// waitStatus waits for a snapshot with status from w.
func waitStatus(t *testing.T, w <-chan jazz.SessionSnapshot, status jazz.SessionPhase) jazz.SessionSnapshot {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		select {
		case snap, ok := <-w:
			if !ok {
				t.Fatalf("the watch ended before %q", status)
			}
			if snap.Status == status {
				return snap
			}
		case <-timeout:
			t.Fatalf("no %q snapshot", status)
		}
	}
}

// A Session follows the app's own sign-in: a DB for the user, replaced
// when they sign out.
func TestSessionFollowsTheBearer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := testServer(t)
	token := "token-alice"
	s := openSession(t, ctx, srv, jazz.Token(func(context.Context, jazz.TokenReason) (string, error) {
		return token, nil
	}), jazz.SessionOptions{})
	w, err := s.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ready := waitStatus(t, w, jazz.SessionReady)
	if ready.User == nil || ready.User.Account == "" {
		t.Fatalf("ready without a user: %+v", ready)
	}
	db, err := s.DB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := ensureShow(ctx, db, "Session Night"); err != nil {
		t.Fatal(err)
	}

	if err := s.SignOut(ctx); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, w, jazz.SessionSignedOut)
	if _, err := s.DB(ctx); !errors.Is(err, jazz.ErrNoUser) {
		t.Fatalf("DB while signed out: %v", err)
	}
	if _, err := db.Account(ctx); !errors.Is(err, jazz.ErrReplaced) {
		t.Fatalf("the signed-out user's DB: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range w {
	}
	if _, err := s.Snapshot(ctx); !errors.Is(err, jazz.ErrClosed) {
		t.Fatalf("a closed session's snapshot: %v", err)
	}
}

// Device accounts: create one, export its key, restore it in another
// session as the same account.
func TestSessionDeviceAccounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := testServer(t)
	s := openSession(t, ctx, srv, nil, jazz.SessionOptions{Start: jazz.StartSignedOut})
	w, err := s.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, w, jazz.SessionSignedOut)
	if err := s.CreateDeviceAccount(ctx); err != nil {
		t.Fatal(err)
	}
	created := waitStatus(t, w, jazz.SessionReady)
	key, err := s.ExportDeviceKey(ctx)
	if err != nil || !strings.HasPrefix(key, "jazz-auth-v1:") {
		t.Fatalf("exported key %q, %v", key, err)
	}

	other := openSession(t, ctx, srv, nil, jazz.SessionOptions{Start: jazz.StartSignedOut})
	ow, err := other.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, ow, jazz.SessionSignedOut)
	if err := other.RestoreDeviceAccount(ctx, key); err != nil {
		t.Fatal(err)
	}
	restored := waitStatus(t, ow, jazz.SessionReady)
	if restored.User == nil || created.User == nil || restored.User.Account != created.User.Account {
		t.Fatalf("restored %+v, created %+v", restored.User, created.User)
	}
}

// After LinkDeviceAccount, the session's DB writes as the linked login:
// what the device wrote keeps the device's login, what the new DB writes
// carries the linked one, and both are the same account's. (A plain
// db.Link on an open app goes on writing with the device's login until it
// reopens.)
func TestWritesAfterASessionsLinkCarryTheLinkedLogin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := testServer(t)
	var token atomic.Value
	token.Store("")
	s := openSession(t, ctx, srv, jazz.Token(func(context.Context, jazz.TokenReason) (string, error) {
		return token.Load().(string), nil
	}), jazz.SessionOptions{Start: jazz.StartWithDevice})
	w, err := s.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	guest := waitStatus(t, w, jazz.SessionReady)
	if guest.User == nil || guest.User.Account == "" {
		t.Fatalf("ready without a guest: %+v", guest)
	}
	account := guest.User.Account
	write := func(db *jazz.DB, name string) {
		t.Helper()
		if _, err := jazzapp.Shows.Insert(ctx, db, jazzapp.NewShow{
			Name: name, Venue: "Hall", Date: "2026-12-01", Doors: "20:00", ChiefAccount: account,
		}, jazz.WaitFor(jazz.WriteGlobal)); err != nil {
			t.Fatalf("writing %q: %v", name, err)
		}
	}
	asGuest, err := s.DB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	write(asGuest, "Before")

	token.Store("token-carol-later")
	if err := s.LinkDeviceAccount(ctx); err != nil {
		t.Fatal(err)
	}
	var linked jazz.SessionSnapshot
	for linked.User == nil || linked.User.Kind != "backend" {
		linked = waitStatus(t, w, jazz.SessionReady)
	}
	asCarol, err := s.DB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := asCarol.Account(ctx); err != nil || got != account {
		t.Fatalf("the linked DB acts as %q (%v), want the guest's account %q", got, err, account)
	}
	write(asCarol, "After")

	type login struct {
		Issuer  string `json:"issuer"`
		Subject string `json:"subject"`
	}
	createdBy := jazz.NewColumn[jazzapp.Show, login]("$createdBy.identity")
	written := func(u *jazz.User) []string {
		t.Helper()
		shows, err := jazzapp.Shows.Query().
			Where(createdBy.Eq(login{u.Issuer, u.Subject})).
			Tier(jazz.ReadRemote).
			All(ctx, asCarol)
		if err != nil {
			t.Fatal(err)
		}
		names := []string{}
		for _, show := range shows {
			names = append(names, show.Name)
		}
		return names
	}
	if got := written(linked.User); len(got) != 1 || got[0] != "After" {
		t.Errorf("written as the linked login %+v: %v, want [After]", linked.User, got)
	}
	if got := written(guest.User); len(got) != 1 || got[0] != "Before" {
		t.Errorf("written as the device's login %+v: %v, want [Before]", guest.User, got)
	}
}
