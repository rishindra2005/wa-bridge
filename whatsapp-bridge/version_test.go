package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func withFetchedVersion(t *testing.T, v *store.WAVersionContainer, err error) {
	t.Helper()
	orig, origVer := fetchLatestWAVersion, store.GetWAVersion()
	fetchLatestWAVersion = func(context.Context) (*store.WAVersionContainer, error) { return v, err }
	t.Cleanup(func() { fetchLatestWAVersion = orig; store.SetWAVersion(origVer) })
}

func TestRefreshWAVersionOnlyMovesForward(t *testing.T) {
	cur := store.GetWAVersion()
	older := store.WAVersionContainer{cur[0], cur[1], cur[2] - 1}
	withFetchedVersion(t, &older, nil)
	if err := refreshWAVersion(context.Background(), waLog.Noop); err != nil || store.GetWAVersion() != cur {
		t.Fatalf("downgraded to %v", store.GetWAVersion())
	}
	newer := store.WAVersionContainer{cur[0], cur[1], cur[2] + 1}
	withFetchedVersion(t, &newer, nil)
	if err := refreshWAVersion(context.Background(), waLog.Noop); err != nil || store.GetWAVersion() != newer {
		t.Fatalf("did not upgrade, got %v", store.GetWAVersion())
	}
	withFetchedVersion(t, nil, errors.New("offline"))
	if refreshWAVersion(context.Background(), waLog.Noop) == nil || store.GetWAVersion() != newer {
		t.Fatal("fetch failure changed the version")
	}
}

func TestOutdatedRefreshesVersionAndRetriesOnItsOwn(t *testing.T) {
	c := newConnectionManager(true)
	refreshes := &atomic.Int32{}
	attempts := &atomic.Int32{}
	c.disconnect = func() {}
	c.refreshVersion = func(context.Context) error { refreshes.Add(1); return nil }
	c.connect = func(context.Context) error {
		if attempts.Add(1) == 1 {
			c.handleEvent(&events.ConnectFailure{Reason: events.ConnectFailureClientOutdated})
		} else {
			c.handleEvent(&events.Connected{})
		}
		return nil
	}
	defer c.close()
	c.reconnect()
	s := waitConnection(t, c, "outdated")
	if s.LastError == nil || s.LastError.Code != "405" || refreshes.Load() != 1 {
		t.Fatalf("startup refresh/405 not recorded: %+v refreshes=%d", s, refreshes.Load())
	}
	c.mu.Lock()
	c.nextRetry = time.Now() // skip the 5s backoff
	c.mu.Unlock()
	c.start()
	deadline := time.Now().Add(3 * time.Second)
	for c.snapshot().State != "connected" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if c.snapshot().State != "connected" || refreshes.Load() != 2 {
		t.Fatalf("no automatic recovery: %+v refreshes=%d", c.snapshot(), refreshes.Load())
	}
	c.mu.Lock()
	strikes := c.outdatedStrikes
	c.mu.Unlock()
	if strikes != 0 {
		t.Fatal("strikes not reset after connecting")
	}
}

func TestOutdatedBackoffGrowsAndCaps(t *testing.T) {
	prev := time.Duration(0)
	for i := 1; i <= 6; i++ {
		d := outdatedBackoff(i)
		if d < prev || d > 30*time.Minute {
			t.Fatalf("strike %d: %v", i, d)
		}
		prev = d
	}
	if outdatedBackoff(1) != 5*time.Second || outdatedBackoff(10) != 30*time.Minute {
		t.Fatal("unexpected backoff bounds")
	}
}
