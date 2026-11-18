package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type avatarFixture struct {
	mux       *http.ServeMux
	dir       string
	infoCalls int
	downloads int
	pictureID string
	noPicture bool
	lastParam *whatsmeow.GetProfilePictureParams
	now       time.Time
	connected bool
}

func newAvatarFixture(t *testing.T) *avatarFixture {
	f := &avatarFixture{pictureID: "p1", now: time.Now(), connected: true}
	f.dir = filepath.Join(t.TempDir(), "avatars")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "http://example.invalid/x.jpg", http.StatusFound)
			return
		}
		f.downloads++
		_, _ = w.Write([]byte("JPEGDATA-" + f.pictureID))
	}))
	t.Cleanup(srv.Close)
	c := srv.Client()
	c.CheckRedirect = avatarCheckRedirect
	c.Timeout = avatarHTTPTimeout
	stubVar(t, &avatarHTTPClient, c)
	stubVar(t, &avatarDir, f.dir)
	stubVar(t, &avatarNow, func() time.Time { return f.now })
	stubVar(t, &avatarNegative, map[string]time.Time{})
	stubVar(t, &waClientReady, func(*whatsmeow.Client) bool { return f.connected })
	stubVar(t, &waGetProfilePictureInfo, func(_ context.Context, _ *whatsmeow.Client, j types.JID, p *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
		f.infoCalls++
		f.lastParam = p
		if f.noPicture {
			return nil, whatsmeow.ErrProfilePictureNotSet
		}
		if p.ExistingID == f.pictureID {
			return nil, nil
		}
		path := "/pic.jpg"
		if j.User == "redir" {
			path = "/redirect"
		}
		return &types.ProfilePictureInfo{ID: f.pictureID, URL: srv.URL + path}, nil
	})
	f.mux = localMux(t, newLocalTestStore(t))
	return f
}

func (f *avatarFixture) get(t *testing.T, jid, full string) (int, map[string]any) {
	q := "/api/avatar?jid=" + url.QueryEscape(jid)
	if full != "" {
		q += "&full=" + full
	}
	return localGET(t, f.mux, q)
}

func TestAvatarCacheMissHitAndRefresh(t *testing.T) {
	f := newAvatarFixture(t)
	jid := "15550001111@s.whatsapp.net"

	code, b := f.get(t, jid, "")
	path, _ := b["path"].(string)
	if code != 200 || b["picture_id"] != "p1" || b["cached"] != false || filepath.Base(path) != jid+".jpg" {
		t.Fatalf("miss: %d %v", code, b)
	}
	if !f.lastParam.Preview {
		t.Fatal("thumbnail request must use Preview")
	}
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("file perms: %v %v", st, err)
	}
	if dst, _ := os.Stat(f.dir); dst.Mode().Perm() != 0o700 {
		t.Fatalf("dir perms %v", dst.Mode().Perm())
	}

	// hit: no network
	code, b = f.get(t, jid, "")
	if code != 200 || b["cached"] != true || f.infoCalls != 1 || f.downloads != 1 {
		t.Fatalf("hit: %d %v calls=%d dl=%d", code, b, f.infoCalls, f.downloads)
	}

	// full variant is a separate file
	code, b = f.get(t, jid, "1")
	if code != 200 || filepath.Base(b["path"].(string)) != jid+"-full.jpg" || f.lastParam.Preview {
		t.Fatalf("full: %d %v", code, b)
	}

	// >24h, unchanged id: revalidate but no download
	f.now = f.now.Add(25 * time.Hour)
	code, b = f.get(t, jid, "")
	if code != 200 || f.lastParam.ExistingID != "p1" || f.downloads != 2 || b["picture_id"] != "p1" {
		t.Fatalf("revalidate: %d %v dl=%d", code, b, f.downloads)
	}
	calls := f.infoCalls
	if code, _ = f.get(t, jid, ""); code != 200 || f.infoCalls != calls {
		t.Fatal("revalidated file should be fresh again")
	}

	// >24h, id changed: re-download
	f.now = f.now.Add(25 * time.Hour)
	f.pictureID = "p2"
	code, b = f.get(t, jid, "")
	data, _ := os.ReadFile(path)
	if code != 200 || b["picture_id"] != "p2" || string(data) != "JPEGDATA-p2" {
		t.Fatalf("changed: %d %v %q", code, b, data)
	}

	// disconnected: stale cached file still served, uncached -> 503
	f.now = f.now.Add(48 * time.Hour)
	f.connected = false
	if code, b = f.get(t, jid, ""); code != 200 || b["picture_id"] != "p2" {
		t.Fatalf("disconnected cached: %d %v", code, b)
	}
	if code, _ = f.get(t, "15550002222@s.whatsapp.net", ""); code != 503 {
		t.Fatalf("disconnected uncached: %d", code)
	}
}

func TestAvatarNegativeCache(t *testing.T) {
	f := newAvatarFixture(t)
	f.noPicture = true
	jid := "120363000000000001@g.us"
	code, b := f.get(t, jid, "")
	if code != 404 || b["message"] != "no picture" || b["success"] != false {
		t.Fatalf("negative: %d %v", code, b)
	}
	f.noPicture = false
	if code, _ = f.get(t, jid, ""); code != 404 || f.infoCalls != 1 {
		t.Fatalf("negative cache not used: %d calls=%d", code, f.infoCalls)
	}
	// marker survives a restart (memory cleared)
	avatarNegative = map[string]time.Time{}
	if code, _ = f.get(t, jid, ""); code != 404 || f.infoCalls != 1 {
		t.Fatalf("marker not used: %d calls=%d", code, f.infoCalls)
	}
	// expires after 6h
	f.now = f.now.Add(7 * time.Hour)
	if code, _ = f.get(t, jid, ""); code != 200 || f.infoCalls != 2 {
		t.Fatalf("after expiry: %d calls=%d", code, f.infoCalls)
	}
	p, _ := avatarFilePath(types.NewJID("120363000000000001", types.GroupServer), false)
	if _, err := os.Stat(p + ".none"); !os.IsNotExist(err) {
		t.Fatal("negative marker not cleared after success")
	}
}

func TestAvatarRejectsNonHTTPSRedirect(t *testing.T) {
	f := newAvatarFixture(t)
	if code, _ := f.get(t, "redir@s.whatsapp.net", ""); code != http.StatusBadGateway {
		t.Fatalf("redirect to http: %d", code)
	}
}

func TestAvatarPathTraversal(t *testing.T) {
	f := newAvatarFixture(t)
	bad := []string{
		"../../etc/passwd@s.whatsapp.net",
		"..@s.whatsapp.net",
		"a/b@g.us",
		`a\b@g.us`,
		"x@../../tmp",
		"/etc/passwd",
		"foo@bar.example",
		"1555@s.whatsapp.net/../../x",
		"",
		"1555%00@s.whatsapp.net",
		"..%2f..%2fx@g.us",
	}
	for _, j := range bad {
		raw := "/api/avatar?jid=" + j
		code, _ := localGET(t, f.mux, raw)
		if code != 400 {
			t.Errorf("jid %q: status %d, want 400", j, code)
		}
	}
	if f.infoCalls != 0 {
		t.Fatalf("traversal reached whatsmeow %d times", f.infoCalls)
	}
	entries, _ := os.ReadDir(filepath.Dir(f.dir))
	for _, e := range entries {
		if e.Name() != "avatars" {
			t.Errorf("unexpected file written: %s", e.Name())
		}
	}
	// device suffix colons are normalised away; names stay in the dir
	p, err := avatarFilePath(types.JID{User: "1555", Device: 3, Server: types.DefaultUserServer}, true)
	if err != nil || filepath.Base(p) != "1555@s.whatsapp.net-full.jpg" || filepath.Dir(p) != f.dir && !filepath.IsAbs(p) {
		t.Fatalf("device path: %q %v", p, err)
	}
}
