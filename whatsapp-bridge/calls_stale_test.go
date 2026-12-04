package main

import (
	"testing"
	"time"
)

func TestCloseStaleCalls(t *testing.T) {
	t.Chdir(t.TempDir())
	ms, err := NewMessageStore()
	if err != nil {
		t.Fatalf("NewMessageStore: %v", err)
	}
	defer func() { _ = ms.Close() }()

	now := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	// Offer times in different zones, to prove the comparison is instant based.
	ist := time.FixedZone("IST", 5*3600+1800)
	pst := time.FixedZone("PST", -8*3600)
	offers := map[string]time.Time{
		"fresh":    now.Add(-30 * time.Second).In(pst),
		"old":      now.Add(-10 * time.Minute).In(ist),
		"old2":     now.Add(-3 * time.Minute).In(pst),
		"answered": now.Add(-10 * time.Minute),
		"rejected": now.Add(-10 * time.Minute),
	}
	for id, ts := range offers {
		if err := ms.StoreCallOffer(id, "chat@s.whatsapp.net", "caller@s.whatsapp.net", ts, false, "voice", false); err != nil {
			t.Fatalf("StoreCallOffer %s: %v", id, err)
		}
	}
	if err := ms.MarkCallAnswered("answered", "chat@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}
	if err := ms.MarkCallRejected("rejected", "chat@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}

	n, err := ms.CloseStaleCalls(now)
	if err != nil {
		t.Fatalf("CloseStaleCalls: %v", err)
	}
	if n != 2 {
		t.Fatalf("closed %d rows, want 2", n)
	}

	get := func(id string) (result string, reason, endedAt *string) {
		t.Helper()
		if err := ms.db.QueryRow(`SELECT result, reason, CAST(ended_at AS TEXT) FROM calls WHERE call_id = ?`, id).
			Scan(&result, &reason, &endedAt); err != nil {
			t.Fatalf("query %s: %v", id, err)
		}
		return
	}
	if r, _, e := get("fresh"); r != "in_progress" || e != nil {
		t.Errorf("fresh: result=%q ended_at=%v, want in_progress/nil", r, e)
	}
	for _, id := range []string{"old", "old2"} {
		r, reason, e := get(id)
		if r != "missed" || reason == nil || *reason != "stale" || e == nil || *e == "" {
			t.Errorf("%s: result=%q reason=%v ended_at=%v, want missed/stale/set", id, r, reason, e)
		}
	}
	if r, reason, _ := get("answered"); r != "answered" || reason != nil {
		t.Errorf("answered changed: %q %v", r, reason)
	}
	if r, reason, _ := get("rejected"); r != "rejected" || reason != nil {
		t.Errorf("rejected changed: %q %v", r, reason)
	}

	// Second run is a no-op.
	if n, err := ms.CloseStaleCalls(now); err != nil || n != 0 {
		t.Errorf("second run: n=%d err=%v", n, err)
	}
}
