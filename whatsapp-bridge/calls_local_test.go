package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func TestOfferCallType(t *testing.T) {
	audio := waBinary.Node{Tag: "audio", Attrs: waBinary.Attrs{"enc": "opus", "rate": "16000"}}
	voice := &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "C1"}, Content: []waBinary.Node{
		audio, {Tag: "net", Attrs: waBinary.Attrs{"medium": "3"}}, {Tag: "encopt", Attrs: waBinary.Attrs{"keygen": "2"}},
	}}
	video := &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "C2"}, Content: []waBinary.Node{
		audio, {Tag: "video", Attrs: waBinary.Attrs{"enc": "vp8", "dec": "vp8"}},
	}}
	nested := &waBinary.Node{Tag: "offer", Content: []waBinary.Node{
		{Tag: "capability", Content: []waBinary.Node{{Tag: "video"}}},
	}}
	attr := &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"media": "video"}}
	bytesContent := &waBinary.Node{Tag: "offer", Content: []byte("video")}

	cases := []struct {
		name string
		n    *waBinary.Node
		want string
	}{
		{"nil", nil, "voice"},
		{"voice", voice, "voice"},
		{"video child", video, "video"},
		{"nested video", nested, "video"},
		{"media attr", attr, "video"},
		{"byte content", bytesContent, "voice"},
	}
	for _, c := range cases {
		if got := offerCallType(c.n); got != c.want {
			t.Errorf("%s: got %q want %q", c.name, got, c.want)
		}
	}
}

func postReject(t *testing.T, mux *http.ServeMux, body string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/call/reject", strings.NewReader(body)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func callRow(t *testing.T, ms *MessageStore, id, chat string) (result string, ended bool) {
	t.Helper()
	var e *time.Time
	if err := ms.db.QueryRow(`SELECT result, ended_at FROM calls WHERE call_id=? AND chat_jid=?`, id, chat).Scan(&result, &e); err != nil {
		t.Fatalf("callRow: %v", err)
	}
	return result, e != nil
}

func TestCallRejectEndpoint(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	caller := "15550001111@s.whatsapp.net"
	if err := ms.StoreCallOffer("RING", caller, caller, time.Now(), false, "voice", false); err != nil {
		t.Fatal(err)
	}
	if err := ms.StoreCallOffer("DONE", caller, caller, time.Now(), false, "voice", false); err != nil {
		t.Fatal(err)
	}
	if err := ms.MarkCallTerminated("DONE", caller, "timeout", time.Now()); err != nil {
		t.Fatal(err)
	}

	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	var gotJID types.JID
	var gotID string
	calls := 0
	stubVar(t, &waRejectCall, func(_ context.Context, _ *whatsmeow.Client, j types.JID, id string) error {
		calls++
		gotJID, gotID = j, id
		return nil
	})

	for _, body := range []string{
		`not json`, `{}`, `{"call_id":"RING"}`, `{"call_id":"RING","caller_jid":"nope"}`,
		`{"call_id":"RING","caller_jid":"123@g.us"}`,
	} {
		if code, b := postReject(t, mux, body); code != 400 || b["success"] != false {
			t.Errorf("%s: %d %v", body, code, b)
		}
	}
	for _, body := range []string{
		`{"call_id":"BOGUS","caller_jid":"` + caller + `"}`,
		`{"call_id":"DONE","caller_jid":"` + caller + `"}`,
		`{"call_id":"RING","caller_jid":"15559999999@s.whatsapp.net"}`,
	} {
		if code, b := postReject(t, mux, body); code != 409 || b["success"] != false {
			t.Errorf("%s: %d %v", body, code, b)
		}
	}
	if calls != 0 {
		t.Fatalf("RejectCall invoked on bad input: %d", calls)
	}

	// disconnected → 503, row untouched
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return false })
	if code, _ := postReject(t, mux, `{"call_id":"RING","caller_jid":"`+caller+`"}`); code != 503 {
		t.Fatalf("disconnected: %d", code)
	}
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })

	// whatsmeow failure → 502, row untouched
	stubVar(t, &waRejectCall, func(context.Context, *whatsmeow.Client, types.JID, string) error { return errors.New("boom") })
	if code, _ := postReject(t, mux, `{"call_id":"RING","caller_jid":"`+caller+`"}`); code != 502 {
		t.Fatalf("reject failure: %d", code)
	}
	if r, _ := callRow(t, ms, "RING", caller); r != "in_progress" {
		t.Fatalf("row changed after failure: %s", r)
	}

	stubVar(t, &waRejectCall, func(_ context.Context, _ *whatsmeow.Client, j types.JID, id string) error {
		calls++
		gotJID, gotID = j, id
		return nil
	})
	// AD-form caller is normalized
	code, b := postReject(t, mux, `{"call_id":"RING","caller_jid":"15550001111:12@s.whatsapp.net"}`)
	if code != 200 || b["success"] != true {
		t.Fatalf("success: %d %v", code, b)
	}
	if calls != 1 || gotID != "RING" || gotJID.String() != caller {
		t.Fatalf("RejectCall args: %d %s %s", calls, gotID, gotJID)
	}
	if r, ended := callRow(t, ms, "RING", caller); r != "rejected" || !ended {
		t.Fatalf("row after reject: %s ended=%v", r, ended)
	}
	// terminate afterwards keeps 'rejected'
	_ = ms.MarkCallTerminated("RING", caller, "", time.Now())
	if r, _ := callRow(t, ms, "RING", caller); r != "rejected" {
		t.Fatalf("after terminate: %s", r)
	}
	// second reject → 409
	if code, _ := postReject(t, mux, `{"call_id":"RING","caller_jid":"`+caller+`"}`); code != 409 {
		t.Fatalf("repeat reject: %d", code)
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/call/reject", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %d", rec.Code)
	}
}
