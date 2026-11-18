package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

var (
	csPN  = types.NewJID("15550001111", types.DefaultUserServer)
	csLID = types.NewJID("99887766", types.HiddenUserServer)
	csGrp = types.NewJID("120363000000000001", types.GroupServer)
)

func stubLIDMap(t *testing.T) {
	t.Helper()
	stubVar(t, &waPNForLID, func(_ context.Context, _ *whatsmeow.Client, l types.JID) (types.JID, error) {
		if l == csLID {
			return csPN, nil
		}
		return types.EmptyJID, nil
	})
	stubVar(t, &waLIDForPN, func(_ context.Context, _ *whatsmeow.Client, p types.JID) (types.JID, error) {
		if p == csPN {
			return csLID, nil
		}
		return types.EmptyJID, nil
	})
}

func chatStateOf(t *testing.T, ms *MessageStore, jid string) (archived, pinned bool, muted sql.NullInt64, ok bool) {
	t.Helper()
	err := ms.db.QueryRow(`SELECT archived, pinned, muted_until FROM chat_state WHERE jid=?`, jid).Scan(&archived, &pinned, &muted)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, muted, false
	} else if err != nil {
		t.Fatal(err)
	}
	return archived, pinned, muted, true
}

func TestChatStateEvents(t *testing.T) {
	ms := newLocalTestStore(t)
	stubLIDMap(t)

	// archive via LID → stored under phone JID
	handleChatStateEvent(nil, ms, &events.Archive{JID: csLID, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}}, nil)
	if a, _, m, ok := chatStateOf(t, ms, csPN.String()); !ok || !a || m.Valid {
		t.Fatalf("archive: ok=%v a=%v m=%v", ok, a, m)
	}
	if _, _, _, ok := chatStateOf(t, ms, csLID.String()); ok {
		t.Fatal("LID row stored")
	}
	// pin only touches pinned
	handleChatStateEvent(nil, ms, &events.Pin{JID: csLID, Action: &waSyncAction.PinAction{Pinned: proto.Bool(true)}}, nil)
	if a, p, _, _ := chatStateOf(t, ms, csPN.String()); !a || !p {
		t.Fatalf("pin: a=%v p=%v", a, p)
	}
	// mute with ms end → seconds
	end := time.Now().Add(8 * time.Hour)
	handleChatStateEvent(nil, ms, &events.Mute{JID: csPN, FromFullSync: true,
		Action: &waSyncAction.MuteAction{Muted: proto.Bool(true), MuteEndTimestamp: proto.Int64(end.UnixMilli())}}, nil)
	if _, _, m, _ := chatStateOf(t, ms, csPN.String()); !m.Valid || m.Int64 != end.Unix() {
		t.Fatalf("mute: %v want %d", m, end.Unix())
	}
	// forever: -1, absent end, far future
	for i, act := range []*waSyncAction.MuteAction{
		{Muted: proto.Bool(true), MuteEndTimestamp: proto.Int64(-1)},
		{Muted: proto.Bool(true)},
		{Muted: proto.Bool(true), MuteEndTimestamp: proto.Int64(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli())},
	} {
		handleChatStateEvent(nil, ms, &events.Mute{JID: csGrp, Action: act}, nil)
		if _, _, m, _ := chatStateOf(t, ms, csGrp.String()); !m.Valid || m.Int64 != -1 {
			t.Fatalf("forever %d: %v", i, m)
		}
	}
	// unmute → NULL; other fields kept
	handleChatStateEvent(nil, ms, &events.Mute{JID: csLID, Action: &waSyncAction.MuteAction{Muted: proto.Bool(false), MuteEndTimestamp: proto.Int64(0)}}, nil)
	if a, p, m, _ := chatStateOf(t, ms, csPN.String()); m.Valid || !a || !p {
		t.Fatalf("unmute: a=%v p=%v m=%v", a, p, m)
	}
	// unarchive, unpin
	handleChatStateEvent(nil, ms, &events.Archive{JID: csPN, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(false)}}, nil)
	handleChatStateEvent(nil, ms, &events.Pin{JID: csPN, Action: &waSyncAction.PinAction{Pinned: proto.Bool(false)}}, nil)
	if a, p, _, _ := chatStateOf(t, ms, csPN.String()); a || p {
		t.Fatalf("clear: a=%v p=%v", a, p)
	}
	// archiving unpins
	handleChatStateEvent(nil, ms, &events.Pin{JID: csGrp, Action: &waSyncAction.PinAction{Pinned: proto.Bool(true)}}, nil)
	handleChatStateEvent(nil, ms, &events.Archive{JID: csGrp, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}}, nil)
	if a, p, _, _ := chatStateOf(t, ms, csGrp.String()); !a || p {
		t.Fatalf("archive unpins: a=%v p=%v", a, p)
	}
	// unmapped LID kept as-is; other events ignored
	other := types.NewJID("123", types.HiddenUserServer)
	handleChatStateEvent(nil, ms, &events.Pin{JID: other, Action: &waSyncAction.PinAction{Pinned: proto.Bool(true)}}, nil)
	if _, p, _, ok := chatStateOf(t, ms, other.String()); !ok || !p {
		t.Fatal("unmapped LID not stored")
	}
	if handleChatStateEvent(nil, ms, &events.Receipt{}, nil) {
		t.Fatal("non chat-state event handled")
	}
}

func postJSON(t *testing.T, mux *http.ServeMux, path, body string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestChatStateResync(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	stubLIDMap(t)

	// pre-existing rows: one will stay, one will change
	_ = ms.setChatArchived(csGrp.String(), true, time.Now())
	_ = ms.setChatPinned("15550002222@s.whatsapp.net", true, time.Now())

	var fetched []appstate.WAPatchName
	stubVar(t, &waFetchAppState, func(_ context.Context, _ *whatsmeow.Client, n appstate.WAPatchName, full, only bool) error {
		if !full || only {
			t.Errorf("fetch args full=%v only=%v", full, only)
		}
		fetched = append(fetched, n)
		return nil
	})
	stubVar(t, &waLoadChatSettings, func(context.Context, *whatsmeow.Client, *MessageStore) ([]waChatSetting, error) {
		return []waChatSetting{
			{ChatJID: csGrp.String(), Archived: true},                         // unchanged
			{ChatJID: "15550002222@s.whatsapp.net", MutedUntil: -1},           // pinned→unpinned, muted
			{ChatJID: csPN.String(), Archived: false, Pinned: true},           // phone row, loses to LID row
			{ChatJID: csLID.String(), Archived: true, MutedUntil: 4102444800}, // new, mapped
			{ChatJID: "bogus"},
		}, nil
	})
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return false })
	if code, _ := postJSON(t, mux, "/api/chats/resync-state", ""); code != 503 {
		t.Fatalf("disconnected: %d", code)
	}
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })

	// whatsmeow failure → 502, not cached
	stubVar(t, &waFetchAppState, func(context.Context, *whatsmeow.Client, appstate.WAPatchName, bool, bool) error {
		return errors.New("boom")
	})
	if code, _ := postJSON(t, mux, "/api/chats/resync-state", ""); code != 502 {
		t.Fatalf("fetch failure: %d", code)
	}
	stubVar(t, &waFetchAppState, func(_ context.Context, _ *whatsmeow.Client, n appstate.WAPatchName, _, _ bool) error {
		fetched = append(fetched, n)
		return nil
	})

	code, b := postJSON(t, mux, "/api/chats/resync-state", "")
	if code != 200 || b["success"] != true || b["changed"] != float64(2) || b["cached"] != false {
		t.Fatalf("resync: %d %v", code, b)
	}
	if len(fetched) != 2 || fetched[0] != appstate.WAPatchRegularLow || fetched[1] != appstate.WAPatchRegularHigh {
		t.Fatalf("fetched %v", fetched)
	}
	if a, p, m, _ := chatStateOf(t, ms, csPN.String()); !a || p || m.Int64 != 4102444800 {
		t.Fatalf("merged row: a=%v p=%v m=%v", a, p, m)
	}
	if _, p, m, _ := chatStateOf(t, ms, "15550002222@s.whatsapp.net"); p || m.Int64 != -1 {
		t.Fatalf("changed row: p=%v m=%v", p, m)
	}

	// rate limit: cached result, no fetch
	fetched = nil
	code, b = postJSON(t, mux, "/api/chats/resync-state", "")
	if code != 200 || b["cached"] != true || b["changed"] != float64(2) || len(fetched) != 0 {
		t.Fatalf("cached: %d %v %v", code, b, fetched)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/chats/resync-state", nil))
	if rec.Code != 405 {
		t.Fatalf("GET: %d", rec.Code)
	}
}

func TestChatStateResyncWindowExpires(t *testing.T) {
	ms := newLocalTestStore(t)
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	calls := 0
	stubVar(t, &waFetchAppState, func(context.Context, *whatsmeow.Client, appstate.WAPatchName, bool, bool) error {
		calls++
		return nil
	})
	stubVar(t, &waLoadChatSettings, func(context.Context, *whatsmeow.Client, *MessageStore) ([]waChatSetting, error) {
		return nil, nil
	})
	now := time.Now()
	cr := &chatStateResyncer{now: func() time.Time { return now }}
	run := func() map[string]any {
		rec := httptest.NewRecorder()
		cr.serve(rec, httptest.NewRequest(http.MethodPost, "/", nil), nil, ms)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out
	}
	run()
	now = now.Add(4 * time.Minute)
	if b := run(); b["cached"] != true || calls != 2 {
		t.Fatalf("within window: %v calls=%d", b, calls)
	}
	now = now.Add(2 * time.Minute)
	if b := run(); b["cached"] != false || calls != 4 {
		t.Fatalf("after window: %v calls=%d", b, calls)
	}
}

func TestChatStateEndpoints(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	stubLIDMap(t)
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	var sent []appstate.PatchInfo
	stubVar(t, &waSendAppState, func(_ context.Context, _ *whatsmeow.Client, p appstate.PatchInfo) error {
		sent = append(sent, p)
		return nil
	})

	// group messages; newest is from someone else
	if _, err := ms.db.Exec(`INSERT INTO chats (jid) VALUES (?)`, csGrp.String()); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	for i, row := range []struct {
		id, sender string
		fromMe     bool
		ts         time.Time
	}{{"OLD", "me", true, t0}, {"NEW", "15550003333", false, t0.Add(time.Minute)}} {
		if _, err := ms.db.Exec(`INSERT INTO messages (id, chat_jid, sender, timestamp, is_from_me) VALUES (?,?,?,?,?)`,
			row.id, csGrp.String(), row.sender, row.ts, row.fromMe); err != nil {
			t.Fatal(i, err)
		}
	}

	bad := map[string][]string{
		"/api/chat/archive": {`nope`, `{}`, `{"jid":"x","archived":true}`, `{"jid":"` + csGrp.String() + `"}`, `{"jid":"1@newsletter","archived":true}`},
		"/api/chat/pin":     {`{"jid":"` + csPN.String() + `"}`, `{"jid":"","pinned":true}`},
		"/api/chat/mute": {`{"jid":"` + csPN.String() + `"}`, `{"jid":"` + csPN.String() + `","until":"x"}`,
			`{"jid":"` + csPN.String() + `","until":5}`, `{"jid":"` + csPN.String() + `","until":-2}`},
	}
	for path, bodies := range bad {
		for _, body := range bodies {
			if code, b := postJSON(t, mux, path, body); code != 400 || b["success"] != false {
				t.Errorf("%s %s: %d %v", path, body, code, b)
			}
		}
	}
	if len(sent) != 0 {
		t.Fatalf("sent on bad input: %d", len(sent))
	}

	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return false })
	if code, _ := postJSON(t, mux, "/api/chat/pin", `{"jid":"`+csPN.String()+`","pinned":true}`); code != 503 {
		t.Fatalf("disconnected: %d", code)
	}
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })

	stubVar(t, &waSendAppState, func(context.Context, *whatsmeow.Client, appstate.PatchInfo) error { return errors.New("boom") })
	if code, _ := postJSON(t, mux, "/api/chat/pin", `{"jid":"`+csPN.String()+`","pinned":true}`); code != 502 {
		t.Fatalf("send failure: %d", code)
	}
	if _, _, _, ok := chatStateOf(t, ms, csPN.String()); ok {
		t.Fatal("row written after failure")
	}
	stubVar(t, &waSendAppState, func(_ context.Context, _ *whatsmeow.Client, p appstate.PatchInfo) error {
		sent = append(sent, p)
		return nil
	})

	// pin via LID input: patch targets the LID, row keyed by phone JID
	if code, b := postJSON(t, mux, "/api/chat/pin", `{"jid":"`+csLID.String()+`","pinned":true}`); code != 200 || b["success"] != true {
		t.Fatalf("pin: %d %v", code, b)
	}
	if p := sent[0]; p.Type != appstate.WAPatchRegularLow || p.Mutations[0].Index[1] != csLID.String() || !p.Mutations[0].Value.GetPinAction().GetPinned() {
		t.Fatalf("pin patch: %+v", p)
	}
	if _, p, _, _ := chatStateOf(t, ms, csPN.String()); !p {
		t.Fatal("pin not stored")
	}

	// archive group: last message key from messages table, unpins
	_ = ms.setChatPinned(csGrp.String(), true, time.Now())
	if code, _ := postJSON(t, mux, "/api/chat/archive", `{"jid":"`+csGrp.String()+`","archived":true}`); code != 200 {
		t.Fatalf("archive: %d", code)
	}
	ap := sent[1]
	rng := ap.Mutations[0].Value.GetArchiveChatAction().GetMessageRange()
	if !ap.Mutations[0].Value.GetArchiveChatAction().GetArchived() || len(ap.Mutations) != 2 {
		t.Fatalf("archive patch: %+v", ap)
	}
	k := rng.GetMessages()[0].GetKey()
	if rng.GetLastMessageTimestamp() != t0.Add(time.Minute).Unix() || k.GetID() != "NEW" || k.GetFromMe() ||
		k.GetRemoteJID() != csGrp.String() || k.GetParticipant() != "15550003333@s.whatsapp.net" {
		t.Fatalf("archive range: %+v", rng)
	}
	if a, p, _, _ := chatStateOf(t, ms, csGrp.String()); !a || p {
		t.Fatalf("archive row: a=%v p=%v", a, p)
	}

	// archive a chat with no messages: no range key
	if code, _ := postJSON(t, mux, "/api/chat/archive", `{"jid":"15550004444@s.whatsapp.net","archived":false}`); code != 200 {
		t.Fatalf("archive empty: %d", code)
	}
	if r := sent[2].Mutations[0].Value.GetArchiveChatAction().GetMessageRange(); len(r.GetMessages()) != 0 || len(sent[2].Mutations) != 1 {
		t.Fatalf("empty chat range: %+v", r)
	}

	// mute: seconds → ms, forever, unmute
	until := time.Now().Add(time.Hour).Unix()
	mustOK := func(body string) {
		t.Helper()
		if code, b := postJSON(t, mux, "/api/chat/mute", body); code != 200 || b["success"] != true {
			t.Fatalf("mute %s: %d %v", body, code, b)
		}
	}
	mustOK(`{"jid":"` + csPN.String() + `","until":` + jsonInt(until) + `}`)
	if m := sent[3].Mutations[0].Value.GetMuteAction(); sent[3].Type != appstate.WAPatchRegularHigh || !m.GetMuted() || m.GetMuteEndTimestamp() != until*1000 {
		t.Fatalf("mute patch: %+v", m)
	}
	if _, _, m, _ := chatStateOf(t, ms, csPN.String()); m.Int64 != until {
		t.Fatalf("mute row: %v", m)
	}
	mustOK(`{"jid":"` + csPN.String() + `","until":-1}`)
	if m := sent[4].Mutations[0].Value.GetMuteAction(); m.GetMuteEndTimestamp() != -1 {
		t.Fatalf("forever patch: %+v", m)
	}
	if _, _, m, _ := chatStateOf(t, ms, csPN.String()); m.Int64 != -1 {
		t.Fatalf("forever row: %v", m)
	}
	mustOK(`{"jid":"` + csPN.String() + `","until":null}`)
	if m := sent[5].Mutations[0].Value.GetMuteAction(); m.GetMuted() {
		t.Fatalf("unmute patch: %+v", m)
	}
	if _, p, m, _ := chatStateOf(t, ms, csPN.String()); m.Valid || !p {
		t.Fatalf("unmute row: %v pinned=%v", m, p)
	}
}

func jsonInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}
