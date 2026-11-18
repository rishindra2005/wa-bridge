package main

// GET /api/avatar?jid=&full=0|1 — profile/group/channel pictures cached on disk.
//
// Files live at store/avatars/<jid with ':'→'_'>[-full].jpg (dir 0700, files
// 0600) with a sidecar <file>.id holding the picture ID. A file younger than
// 24 h is served without touching the network. Older files are revalidated by
// passing the cached ID as ExistingID (whatsmeow returns nil when unchanged)
// and re-downloaded only when the ID changed. "No picture" (not set or hidden
// from us) is remembered for 6 h in memory and as a <file>.none marker.
// While disconnected a cached file is still served, however old.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

const (
	avatarFreshFor    = 24 * time.Hour
	avatarNegativeFor = 6 * time.Hour
	avatarMaxBytes    = 10 << 20
	avatarHTTPTimeout = 15 * time.Second
)

var (
	avatarDir = filepath.Join("store", "avatars")
	avatarNow = time.Now

	avatarHTTPClient = &http.Client{Timeout: avatarHTTPTimeout, CheckRedirect: avatarCheckRedirect}

	avatarLocks    sync.Map // path -> *sync.Mutex
	avatarNegMu    sync.Mutex
	avatarNegative = map[string]time.Time{} // path -> when "no picture" was seen

	avatarNameRe = regexp.MustCompile(`^[0-9A-Za-z._\-]+@(s\.whatsapp\.net|lid|g\.us|newsletter|broadcast)$`)

	errNoPicture = errors.New("no picture")
)

func avatarCheckRedirect(req *http.Request, via []*http.Request) error {
	if req.URL.Scheme != "https" {
		return fmt.Errorf("refusing non-https redirect to %s", req.URL.Scheme)
	}
	if len(via) >= 5 {
		return errors.New("too many redirects")
	}
	return nil
}

type avatarJSON struct {
	Path      string  `json:"path"`
	PictureID *string `json:"picture_id"`
	Cached    bool    `json:"cached"`
}

// avatarFilePath returns the absolute cache path for jid, rejecting anything
// that could escape the avatar directory.
func avatarFilePath(jid types.JID, full bool) (string, error) {
	jidStr := jid.ToNonAD().String()
	if !avatarNameRe.MatchString(jidStr) || strings.Contains(jidStr, "..") {
		return "", errors.New("invalid jid")
	}
	name := strings.ReplaceAll(jidStr, ":", "_")
	if full {
		name += "-full"
	}
	name += ".jpg"
	root, err := filepath.Abs(avatarDir)
	if err != nil {
		return "", err
	}
	p := filepath.Join(root, name)
	if filepath.Dir(p) != root || !pathWithin(root, p) {
		return "", errors.New("invalid jid")
	}
	return p, nil
}

func avatarLock(path string) func() {
	m, _ := avatarLocks.LoadOrStore(path, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func avatarIsNegative(path string) bool {
	now := avatarNow()
	avatarNegMu.Lock()
	t, ok := avatarNegative[path]
	avatarNegMu.Unlock()
	if ok && now.Sub(t) < avatarNegativeFor {
		return true
	}
	if st, err := os.Stat(path + ".none"); err == nil && now.Sub(st.ModTime()) < avatarNegativeFor {
		avatarNegMu.Lock()
		avatarNegative[path] = st.ModTime()
		avatarNegMu.Unlock()
		return true
	}
	return false
}

func avatarSetNegative(path string) {
	now := avatarNow()
	avatarNegMu.Lock()
	avatarNegative[path] = now
	avatarNegMu.Unlock()
	_ = os.Remove(path)
	_ = os.Remove(path + ".id")
	if err := os.WriteFile(path+".none", nil, 0o600); err == nil {
		_ = os.Chtimes(path+".none", now, now)
	}
}

func avatarClearNegative(path string) {
	avatarNegMu.Lock()
	delete(avatarNegative, path)
	avatarNegMu.Unlock()
	_ = os.Remove(path + ".none")
}

// avatarCached returns the cached picture ID and file age, ok=false if absent.
func avatarCached(path string) (id string, age time.Duration, ok bool) {
	st, err := os.Stat(path)
	if err != nil || !st.Mode().IsRegular() {
		return "", 0, false
	}
	b, _ := os.ReadFile(path + ".id")
	return strings.TrimSpace(string(b)), avatarNow().Sub(st.ModTime()), true
}

func avatarResponse(path, id string, cached bool) avatarJSON {
	return avatarJSON{Path: path, PictureID: nullableString(id), Cached: cached}
}

// avatarDownload fetches url into path atomically with 0600 permissions.
func avatarDownload(ctx context.Context, url, path string) error {
	if !strings.HasPrefix(url, "https://") {
		return errors.New("refusing non-https picture URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := avatarHTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("picture download returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, avatarMaxBytes+1))
	if err != nil {
		return err
	}
	if len(data) == 0 || len(data) > avatarMaxBytes {
		return fmt.Errorf("picture has invalid size %d", len(data))
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".avatar-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func writeAvatarID(path, id string) {
	_ = os.WriteFile(path+".id", []byte(id), 0o600)
}

// avatarLookupInfo asks WhatsApp for the picture. Returns (nil, nil) when the
// picture is unchanged from existingID, errNoPicture when there is none.
func avatarLookupInfo(ctx context.Context, client *whatsmeow.Client, store *MessageStore, jid types.JID, full bool, existingID string) (*types.ProfilePictureInfo, error) {
	if jid.Server == types.NewsletterServer {
		n, err := waGetNewsletterInfo(ctx, client, jid)
		if err != nil {
			return nil, err
		}
		pic := &n.ThreadMeta.Preview
		if full && n.ThreadMeta.Picture != nil {
			pic = n.ThreadMeta.Picture
		}
		if pic.ID == "" || (pic.URL == "" && pic.DirectPath == "") {
			return nil, errNoPicture
		}
		if pic.ID == existingID {
			return nil, nil
		}
		info := *pic
		if info.URL == "" {
			info.URL = "https://mmg.whatsapp.net" + info.DirectPath
		}
		return &info, nil
	}
	params := &whatsmeow.GetProfilePictureParams{Preview: !full, ExistingID: existingID}
	if jid.Server == types.GroupServer && store != nil && store.db != nil {
		var chatType string
		if err := store.db.QueryRow(`SELECT chat_type FROM chat_meta WHERE jid = ?`, jid.String()).Scan(&chatType); err == nil && chatType == "community" {
			params.IsCommunity = true
		}
	}
	info, err := waGetProfilePictureInfo(ctx, client, jid, params)
	if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) {
		return nil, errNoPicture
	}
	if err != nil {
		return nil, err
	}
	if info != nil && info.URL == "" {
		return nil, errNoPicture
	}
	return info, nil
}

func registerAvatarEndpoint(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/avatar", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid, err := parseQueryJID(r)
		if err != nil {
			writeLocalError(w, http.StatusBadRequest, err.Error())
			return
		}
		fullParam := r.URL.Query().Get("full")
		full := fullParam == "1" || fullParam == "true"
		path, err := avatarFilePath(jid, full)
		if err != nil {
			writeLocalError(w, http.StatusBadRequest, err.Error())
			return
		}
		status, body := serveAvatar(r.Context(), client, store, jid, full, path)
		writeLocalJSON(w, status, body)
	}))
}

func serveAvatar(ctx context.Context, client *whatsmeow.Client, store *MessageStore, jid types.JID, full bool, path string) (int, any) {
	unlock := avatarLock(path)
	defer unlock()

	noPicture := SendMessageResponse{Success: false, Message: "no picture"}
	if avatarIsNegative(path) {
		return http.StatusNotFound, noPicture
	}
	cachedID, age, have := avatarCached(path)
	if have && age < avatarFreshFor {
		return http.StatusOK, avatarResponse(path, cachedID, true)
	}
	if !waClientReady(client) {
		if have {
			return http.StatusOK, avatarResponse(path, cachedID, true)
		}
		return http.StatusServiceUnavailable, SendMessageResponse{Success: false, Message: notConnectedMessage}
	}
	if err := ensureOwnerOnlyDirectory(filepath.Dir(path)); err != nil {
		return http.StatusInternalServerError, SendMessageResponse{Success: false, Message: "cannot create avatar directory"}
	}

	ctx, cancel := context.WithTimeout(ctx, liveCallTimeout)
	defer cancel()
	existing := ""
	if have {
		existing = cachedID
	}
	info, err := avatarLookupInfo(ctx, client, store, jid, full, existing)
	switch {
	case errors.Is(err, errNoPicture):
		avatarSetNegative(path)
		return http.StatusNotFound, noPicture
	case err != nil:
		if have {
			return http.StatusOK, avatarResponse(path, cachedID, true)
		}
		return http.StatusBadGateway, SendMessageResponse{Success: false, Message: fmt.Sprintf("failed to get picture info: %v", err)}
	case info == nil || (have && info.ID != "" && info.ID == cachedID):
		if !have {
			avatarSetNegative(path)
			return http.StatusNotFound, noPicture
		}
		now := avatarNow()
		_ = os.Chtimes(path, now, now)
		return http.StatusOK, avatarResponse(path, cachedID, true)
	}

	dctx, dcancel := context.WithTimeout(ctx, avatarHTTPTimeout)
	defer dcancel()
	if err := avatarDownload(dctx, info.URL, path); err != nil {
		if have {
			return http.StatusOK, avatarResponse(path, cachedID, true)
		}
		return http.StatusBadGateway, SendMessageResponse{Success: false, Message: fmt.Sprintf("failed to download picture: %v", err)}
	}
	now := avatarNow()
	_ = os.Chtimes(path, now, now)
	writeAvatarID(path, info.ID)
	avatarClearNegative(path)
	return http.StatusOK, avatarResponse(path, info.ID, false)
}
