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
	"go.mau.fi/whatsmeow/proto/waVnameCert"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func localGET(t *testing.T, mux *http.ServeMux, url string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, url, nil))
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

func localMux(t *testing.T, ms *MessageStore) *http.ServeMux {
	mux := http.NewServeMux()
	registerWADeskEndpoints(mux, identityAuth, nil, ms)
	return mux
}

func TestProfileEndpoint(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	pn := types.NewJID("15550001111", types.DefaultUserServer)
	lid := types.NewJID("99887766", types.HiddenUserServer)
	biz := types.NewJID("15550009999", types.DefaultUserServer)

	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	stubVar(t, &waPNForLID, func(_ context.Context, _ *whatsmeow.Client, l types.JID) (types.JID, error) {
		if l == lid {
			return pn, nil
		}
		return types.EmptyJID, nil
	})
	var queried []types.JID
	stubVar(t, &waGetUserInfo, func(_ context.Context, _ *whatsmeow.Client, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		queried = append(queried, jids...)
		switch jids[0] {
		case pn:
			return map[types.JID]types.UserInfo{pn: {Status: "hello", PictureID: "123", Devices: []types.JID{pn, pn}}}, nil
		case biz:
			return map[types.JID]types.UserInfo{biz: {VerifiedName: &types.VerifiedName{
				Details: &waVnameCert.VerifiedNameCertificate_Details{VerifiedName: proto.String("Shop")}}}}, nil
		}
		return map[types.JID]types.UserInfo{}, nil
	})
	stubVar(t, &waGetContact, func(_ context.Context, _ *whatsmeow.Client, j types.JID) (types.ContactInfo, error) {
		if j == pn {
			return types.ContactInfo{Found: true, PushName: "Pushy"}, nil
		}
		return types.ContactInfo{}, nil
	})
	bizErr := false
	stubVar(t, &waGetBusinessProfile, func(context.Context, *whatsmeow.Client, types.JID) (*types.BusinessProfile, error) {
		if bizErr {
			return nil, errors.New("nope")
		}
		return &types.BusinessProfile{Email: "a@b.c", Address: "street",
			Categories: []types.Category{{Name: "Retail"}}, ProfileOptions: map[string]string{}}, nil
	})

	code, b := localGET(t, mux, "/api/profile?jid=15550001111@s.whatsapp.net")
	if code != 200 || b["push_name"] != "Pushy" || b["about"] != "hello" || b["picture_id"] != "123" ||
		b["devices"].(float64) != 2 || b["business"] != nil || b["verified_name"] != nil || b["jid"] != pn.String() {
		t.Fatalf("pn profile: %d %v", code, b)
	}
	if _, ok := b["about_set_at"]; !ok {
		t.Fatal("about_set_at key missing")
	}

	code, b = localGET(t, mux, "/api/profile?jid=99887766@lid")
	if code != 200 || b["jid"] != lid.String() || b["push_name"] != "Pushy" || queried[len(queried)-1] != pn {
		t.Fatalf("lid profile: %d %v queried=%v", code, b, queried)
	}

	code, b = localGET(t, mux, "/api/profile?jid=15550009999@s.whatsapp.net")
	bz, _ := b["business"].(map[string]any)
	if code != 200 || b["verified_name"] != "Shop" || bz == nil || bz["category"] != "Retail" || bz["email"] != "a@b.c" {
		t.Fatalf("biz profile: %d %v", code, b)
	}
	bizErr = true
	code, b = localGET(t, mux, "/api/profile?jid=15550009999@s.whatsapp.net")
	if code != 200 || b["business"] != nil {
		t.Fatalf("biz error tolerated: %d %v", code, b)
	}

	for url, want := range map[string]int{
		"/api/profile?jid=15550005555@s.whatsapp.net": 404, // unknown
		"/api/profile?jid=1203630001@g.us":            404, // non-user
		"/api/profile":                                400,
		"/api/profile?jid=nonsense":                   400,
		"/api/profile?jid=../x@s.whatsapp.net":        400,
	} {
		if code, _ := localGET(t, mux, url); code != want {
			t.Errorf("%s: %d, want %d", url, code, want)
		}
	}
}

func TestGroupEndpoint(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	if _, err := ms.db.Exec(`INSERT INTO chats (jid, name) VALUES ('1100@g.us', 'Group 1100')`); err != nil {
		t.Fatal(err)
	}
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	created := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	stubVar(t, &waGetGroupInfo, func(_ context.Context, _ *whatsmeow.Client, j types.JID) (*types.GroupInfo, error) {
		if j.User == "404" {
			return nil, whatsmeow.ErrGroupNotFound
		}
		return &types.GroupInfo{
			JID:           j,
			OwnerJID:      types.NewJID("777", types.HiddenUserServer),
			OwnerPN:       types.NewJID("15550001111", types.DefaultUserServer),
			GroupName:     types.GroupName{Name: "Comm"},
			GroupTopic:    types.GroupTopic{Topic: "desc"},
			GroupParent:   types.GroupParent{IsParent: j.User == "1100"},
			GroupAnnounce: types.GroupAnnounce{IsAnnounce: true},
			GroupCreated:  created,
			Participants: []types.GroupParticipant{{
				JID: types.NewJID("777", types.HiddenUserServer), LID: types.NewJID("777", types.HiddenUserServer),
				PhoneNumber: types.NewJID("15550001111", types.DefaultUserServer), IsAdmin: true, IsSuperAdmin: true,
			}, {JID: types.NewJID("888", types.HiddenUserServer), DisplayName: "+1∙∙∙80"}},
		}, nil
	})
	stubVar(t, &waGetSubGroups, func(context.Context, *whatsmeow.Client, types.JID) ([]*types.GroupLinkTarget, error) {
		return []*types.GroupLinkTarget{{JID: types.NewJID("1101", types.GroupServer), GroupName: types.GroupName{Name: "Sub"}}}, nil
	})

	code, b := localGET(t, mux, "/api/group?jid=1100@g.us")
	parts, _ := b["participants"].([]any)
	subs, _ := b["sub_groups"].([]any)
	if code != 200 || b["name"] != "Comm" || b["topic"] != "desc" || b["is_parent"] != true || b["announce"] != true ||
		b["creator"] != "15550001111@s.whatsapp.net" || b["created_at"] != "2024-01-02T03:04:05Z" || len(parts) != 2 || len(subs) != 1 {
		t.Fatalf("group: %d %v", code, b)
	}
	p0 := parts[0].(map[string]any)
	if p0["phone_jid"] != "15550001111@s.whatsapp.net" || p0["lid"] != "777@lid" || p0["is_super_admin"] != true {
		t.Fatalf("participant: %v", p0)
	}
	if p1 := parts[1].(map[string]any); p1["display_name"] != "+1∙∙∙80" || p1["phone_jid"] != nil {
		t.Fatalf("participant 2: %v", p1)
	}
	if n, _ := chatName(t, ms, "1100@g.us"); n != "Comm" {
		t.Fatalf("placeholder not replaced: %q", n)
	}
	var typ string
	_ = ms.db.QueryRow(`SELECT chat_type FROM chat_meta WHERE jid='1100@g.us'`).Scan(&typ)
	if typ != "community" {
		t.Fatalf("chat_meta type %q", typ)
	}

	code, b = localGET(t, mux, "/api/group?jid=1200@g.us")
	if _, has := b["sub_groups"]; code != 200 || has {
		t.Fatalf("non-parent has sub_groups: %v", b)
	}
	var chats int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM chats`).Scan(&chats)
	if chats != 1 {
		t.Fatalf("group fetch inserted chats: %d", chats)
	}
	if code, _ := localGET(t, mux, "/api/group?jid=404@g.us"); code != 404 {
		t.Fatalf("missing group: %d", code)
	}
	if code, _ := localGET(t, mux, "/api/group?jid=1555@s.whatsapp.net"); code != 400 {
		t.Fatalf("non-group: %d", code)
	}
}

func TestNewsletterEndpoint(t *testing.T) {
	ms := newLocalTestStore(t)
	mux := localMux(t, ms)
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return true })
	stubVar(t, &waGetNewsletterInfo, func(_ context.Context, _ *whatsmeow.Client, j types.JID) (*types.NewsletterMetadata, error) {
		return &types.NewsletterMetadata{ID: j, ThreadMeta: types.NewsletterThreadMetadata{
			Name: types.NewsletterText{Text: "News"}, Description: types.NewsletterText{Text: "d"},
			SubscriberCount: 42, VerificationState: types.NewsletterVerificationStateVerified,
			Preview: types.ProfilePictureInfo{ID: "pic1"}}}, nil
	})
	code, b := localGET(t, mux, "/api/newsletter?jid=120363399245938473@newsletter")
	if code != 200 || b["name"] != "News" || b["description"] != "d" || b["subscribers"].(float64) != 42 ||
		b["verified"] != true || b["picture_id"] != "pic1" || b["jid"] != "120363399245938473@newsletter" {
		t.Fatalf("newsletter: %d %v", code, b)
	}
	if code, _ := localGET(t, mux, "/api/newsletter?jid=1@g.us"); code != 400 {
		t.Fatalf("non-newsletter: %d", code)
	}
}

func TestLiveEndpointsDisconnected(t *testing.T) {
	mux := localMux(t, newLocalTestStore(t))
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return false })
	for _, u := range []string{
		"/api/profile?jid=1555@s.whatsapp.net", "/api/group?jid=1@g.us", "/api/newsletter?jid=1@newsletter",
	} {
		if code, b := localGET(t, mux, u); code != 503 || b["success"] != false {
			t.Errorf("%s: %d %v", u, code, b)
		}
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/profile?jid=1555@s.whatsapp.net", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST profile: %d", rec.Code)
	}
}
