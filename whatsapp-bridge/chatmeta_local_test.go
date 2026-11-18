package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

func identityAuth(h http.HandlerFunc) http.HandlerFunc { return h }

func chatName(t *testing.T, ms *MessageStore, jid string) (string, bool) {
	t.Helper()
	var n *string
	err := ms.db.QueryRow(`SELECT name FROM chats WHERE jid=?`, jid).Scan(&n)
	if err != nil {
		return "", false
	}
	if n == nil {
		return "<NULL>", true
	}
	return *n, true
}

func stubRefreshData(t *testing.T, groups []*types.GroupInfo, nls []*types.NewsletterMetadata) *int {
	calls := 0
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	stubVar(t, &waGetJoinedGroups, func(context.Context, *whatsmeow.Client) ([]*types.GroupInfo, error) {
		calls++
		return groups, nil
	})
	stubVar(t, &waGetSubscribedNewsletters, func(context.Context, *whatsmeow.Client) ([]*types.NewsletterMetadata, error) {
		return nls, nil
	})
	return &calls
}

func TestChatsRefreshRenamingRules(t *testing.T) {
	ms := newLocalTestStore(t)
	g := func(u string) types.JID { return types.NewJID(u, types.GroupServer) }
	_, err := ms.db.Exec(`INSERT INTO chats (jid, name) VALUES
		('1001@g.us', NULL), ('1002@g.us', ''), ('1003@g.us', '1003'), ('1004@g.us', 'Group 1004'),
		('1005@g.us', 'My Real Name'), ('1006@g.us', '98765'), ('1007@g.us', 'Group 999x'),
		('2001@newsletter', '2001')`)
	if err != nil {
		t.Fatal(err)
	}
	parent := g("1100")
	groups := []*types.GroupInfo{
		{JID: g("1001"), GroupName: types.GroupName{Name: "Null Named"}},
		{JID: g("1002"), GroupName: types.GroupName{Name: "Empty Named"}},
		{JID: g("1003"), GroupName: types.GroupName{Name: "Digits Named"}, GroupLinkedParent: types.GroupLinkedParent{LinkedParentJID: parent}},
		{JID: g("1004"), GroupName: types.GroupName{Name: "Group Named"}, GroupTopic: types.GroupTopic{Topic: "about"}},
		{JID: g("1005"), GroupName: types.GroupName{Name: "Server Name"}},  // real name kept
		{JID: g("1006"), GroupName: types.GroupName{Name: "All Digits"}},   // all digits replaced
		{JID: g("1007"), GroupName: types.GroupName{Name: "Should Not"}},   // not a placeholder
		{JID: g("1008"), GroupName: types.GroupName{Name: "Not In Chats"}}, // never inserted
		{JID: parent, GroupName: types.GroupName{Name: "Community"}, GroupParent: types.GroupParent{IsParent: true}},
		{JID: g("1009"), GroupName: types.GroupName{Name: ""}},
	}
	nls := []*types.NewsletterMetadata{{ID: types.NewJID("2001", types.NewsletterServer),
		ThreadMeta: types.NewsletterThreadMetadata{Name: types.NewsletterText{Text: "Channel"}}}}
	stubRefreshData(t, groups, nls)

	res, err := refreshChats(context.Background(), nil, ms, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if res.Groups != 9 || res.Communities != 1 || res.Channels != 1 || res.Renamed != 6 {
		t.Fatalf("result = %+v", res)
	}
	want := map[string]string{
		"1001@g.us": "Null Named", "1002@g.us": "Empty Named", "1003@g.us": "Digits Named",
		"1004@g.us": "Group Named", "1005@g.us": "My Real Name", "1006@g.us": "All Digits",
		"1007@g.us": "Group 999x", "2001@newsletter": "Channel",
	}
	for jid, w := range want {
		if got, _ := chatName(t, ms, jid); got != w {
			t.Errorf("%s name = %q, want %q", jid, got, w)
		}
	}
	var chats int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM chats`).Scan(&chats)
	if chats != 8 {
		t.Fatalf("chats rows = %d, want 8 (refresh must never INSERT)", chats)
	}
	var typ string
	var parentJID *string
	_ = ms.db.QueryRow(`SELECT chat_type, parent_jid FROM chat_meta WHERE jid='1003@g.us'`).Scan(&typ, &parentJID)
	if typ != "group" || parentJID == nil || *parentJID != "1100@g.us" {
		t.Errorf("1003 meta = %q %v", typ, parentJID)
	}
	_ = ms.db.QueryRow(`SELECT chat_type FROM chat_meta WHERE jid='1100@g.us'`).Scan(&typ)
	if typ != "community" {
		t.Errorf("1100 type = %q", typ)
	}
	_ = ms.db.QueryRow(`SELECT chat_type FROM chat_meta WHERE jid='2001@newsletter'`).Scan(&typ)
	if typ != "channel" {
		t.Errorf("newsletter type = %q", typ)
	}
	var meta int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM chat_meta`).Scan(&meta)
	if meta != 11 {
		t.Errorf("chat_meta rows = %d, want 11", meta)
	}

	// idempotent: second run renames nothing
	res2, err := refreshChats(context.Background(), nil, ms, time.Now())
	if err != nil || res2.Renamed != 0 {
		t.Fatalf("second run = %+v, %v", res2, err)
	}
}

func TestChatsRefreshEndpointRateLimit(t *testing.T) {
	ms := newLocalTestStore(t)
	calls := stubRefreshData(t, []*types.GroupInfo{{JID: types.NewJID("1", types.GroupServer)}}, nil)
	mux := http.NewServeMux()
	registerWADeskEndpoints(mux, identityAuth, nil, ms)

	do := func() chatRefreshResult {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/chats/refresh", nil))
		if rec.Code != 200 {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
		var r chatRefreshResult
		_ = json.Unmarshal(rec.Body.Bytes(), &r)
		return r
	}
	r1 := do()
	r2 := do()
	if *calls != 1 || r1.Cached || !r2.Cached || r2.Groups != 1 || !r2.Success {
		t.Fatalf("calls=%d r1=%+v r2=%+v", *calls, r1, r2)
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/chats/refresh", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d", rec.Code)
	}
}

func TestChatsRefreshDisconnectedAndError(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := http.NewServeMux()
	registerWADeskEndpoints(mux, identityAuth, nil, ms)
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return false })
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/chats/refresh", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("disconnected status = %d", rec.Code)
	}

	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	stubVar(t, &waGetJoinedGroups, func(context.Context, *whatsmeow.Client) ([]*types.GroupInfo, error) {
		return nil, errors.New("boom")
	})
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/chats/refresh", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("error status = %d", rec.Code)
	}
	// failures are not cached
	stubRefreshData(t, nil, nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/chats/refresh", nil))
	if rec.Code != 200 {
		t.Fatalf("after error status = %d", rec.Code)
	}
}
