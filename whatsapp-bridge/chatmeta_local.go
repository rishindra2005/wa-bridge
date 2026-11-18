package main

// Chat metadata for wa-desk: chat_meta table + POST /api/chats/refresh.
//
// The refresh asks WhatsApp for every joined group (communities are groups
// with IsParent; sub-groups carry LinkedParentJID) and every subscribed
// channel, writes chat_meta, and replaces placeholder names in chats.name
// (NULL, empty, all digits, the bare JID user or "Group <id>"). It only ever
// UPDATEs existing chats rows; it never creates chats.
//
// This file also holds the helpers shared by the other *_local.go endpoints
// (function variables wrapping whatsmeow calls so tests can stub them, JSON
// errors, readiness check) and registerWADeskEndpoints, the single mux hook.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// ---- whatsmeow call seams (overridden in tests) ----

var (
	waClientReady = func(c *whatsmeow.Client) bool {
		return c != nil && c.IsConnected() && c.Store != nil && c.Store.ID != nil
	}
	waGetJoinedGroups = func(ctx context.Context, c *whatsmeow.Client) ([]*types.GroupInfo, error) {
		return c.GetJoinedGroups(ctx)
	}
	waGetSubscribedNewsletters = func(ctx context.Context, c *whatsmeow.Client) ([]*types.NewsletterMetadata, error) {
		return c.GetSubscribedNewsletters(ctx)
	}
	waGetGroupInfo = func(ctx context.Context, c *whatsmeow.Client, jid types.JID) (*types.GroupInfo, error) {
		return c.GetGroupInfo(ctx, jid)
	}
	waGetSubGroups = func(ctx context.Context, c *whatsmeow.Client, jid types.JID) ([]*types.GroupLinkTarget, error) {
		return c.GetSubGroups(ctx, jid)
	}
	waGetNewsletterInfo = func(ctx context.Context, c *whatsmeow.Client, jid types.JID) (*types.NewsletterMetadata, error) {
		return c.GetNewsletterInfo(ctx, jid)
	}
	waGetUserInfo = func(ctx context.Context, c *whatsmeow.Client, jids []types.JID) (map[types.JID]types.UserInfo, error) {
		return c.GetUserInfo(ctx, jids)
	}
	waGetBusinessProfile = func(ctx context.Context, c *whatsmeow.Client, jid types.JID) (*types.BusinessProfile, error) {
		return c.GetBusinessProfile(ctx, jid)
	}
	waGetContact = func(ctx context.Context, c *whatsmeow.Client, jid types.JID) (types.ContactInfo, error) {
		if c == nil || c.Store == nil || c.Store.Contacts == nil {
			return types.ContactInfo{}, nil
		}
		return c.Store.Contacts.GetContact(ctx, jid)
	}
	waPNForLID = func(ctx context.Context, c *whatsmeow.Client, lid types.JID) (types.JID, error) {
		if c == nil || c.Store == nil || c.Store.LIDs == nil {
			return types.EmptyJID, nil
		}
		return c.Store.LIDs.GetPNForLID(ctx, lid)
	}
	waGetProfilePictureInfo = func(ctx context.Context, c *whatsmeow.Client, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
		return c.GetProfilePictureInfo(ctx, jid, params)
	}
)

// liveCallTimeout bounds every whatsmeow query made from a REST handler.
const liveCallTimeout = 30 * time.Second

func writeLocalJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	if status != http.StatusOK {
		w.WriteHeader(status)
	}
	_ = json.NewEncoder(w).Encode(v)
}

func writeLocalError(w http.ResponseWriter, status int, msg string) {
	writeLocalJSON(w, status, SendMessageResponse{Success: false, Message: msg})
}

const notConnectedMessage = "WhatsApp client is not connected. Please wait for reconnection."

// parseQueryJID reads ?jid=, parses it strictly and returns its non-AD form.
func parseQueryJID(r *http.Request) (types.JID, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("jid"))
	if raw == "" {
		return types.EmptyJID, fmt.Errorf("jid is required")
	}
	if !strings.Contains(raw, "@") || strings.ContainsAny(raw, "/\\\x00") || strings.Contains(raw, "..") {
		return types.EmptyJID, fmt.Errorf("invalid jid")
	}
	jid, err := types.ParseJID(raw)
	if err != nil || jid.User == "" || jid.Server == "" {
		return types.EmptyJID, fmt.Errorf("invalid jid")
	}
	return jid.ToNonAD(), nil
}

func nullableJID(j types.JID) *string {
	if j.IsEmpty() {
		return nil
	}
	s := j.ToNonAD().String()
	return &s
}

func nullableString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// registerWADeskEndpoints wires all wa-desk endpoints onto the mux.
func registerWADeskEndpoints(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, messageStore *MessageStore) {
	refresher := &chatRefresher{}
	mux.HandleFunc("/api/chats/refresh", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		refresher.serve(w, r, client, messageStore)
	}))
	registerProfileEndpoints(mux, auth, client, messageStore)
	registerAvatarEndpoint(mux, auth, client, messageStore)
	registerCallEndpoints(mux, auth, client, messageStore)
	registerChatStateEndpoints(mux, auth, client, messageStore)
	registerCallLogEndpoints(mux, auth, client, messageStore)
}

// ensureLocalSchema creates the wa-desk tables. Called from ensureMessageStoreSchema.
func ensureLocalSchema(db *sql.DB) error {
	if err := ensureReceiptsSchema(db); err != nil {
		return fmt.Errorf("failed to create message_receipts: %w", err)
	}
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS chat_meta (
			jid TEXT PRIMARY KEY,
			chat_type TEXT NOT NULL,
			parent_jid TEXT,
			name TEXT,
			description TEXT,
			updated_at TIMESTAMP
		);
	`); err != nil {
		return fmt.Errorf("failed to create chat_meta: %w", err)
	}
	if err := ensureChatStateSchema(db); err != nil {
		return fmt.Errorf("failed to create chat_state: %w", err)
	}
	return nil
}

// ---- chat_meta writes ----

type chatMetaRow struct {
	JID         string
	ChatType    string // group | community | channel | broadcast
	ParentJID   string
	Name        string
	Description string
}

// sqlExecer is satisfied by *sql.DB and *sql.Tx.
type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

func upsertChatMeta(db sqlExecer, row chatMetaRow, now time.Time) error {
	_, err := db.Exec(`
		INSERT INTO chat_meta (jid, chat_type, parent_jid, name, description, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			chat_type = excluded.chat_type,
			parent_jid = excluded.parent_jid,
			name = COALESCE(excluded.name, chat_meta.name),
			description = excluded.description,
			updated_at = excluded.updated_at`,
		row.JID, row.ChatType, nullableString(row.ParentJID), nullableString(row.Name),
		nullableString(row.Description), now.UTC())
	return err
}

// placeholderNameSQL matches the bridge's fallback chat names (see
// isPlaceholderChatName in main.go and _is_placeholder_chat_name in the Python
// server), plus any all-digit name. Args: bare user, "Group <user>".
const placeholderNameSQL = `(name IS NULL OR name = '' OR name = ? OR name = ?
	OR (name GLOB '[0-9]*' AND name NOT GLOB '*[^0-9]*'))`

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// isPlaceholderForRefresh mirrors placeholderNameSQL in Go.
func isPlaceholderForRefresh(name string, jid types.JID) bool {
	return isPlaceholderChatName(name, jid) || isAllDigits(name)
}

// renamePlaceholderChat sets chats.name = name only when the row exists and
// its current name is a placeholder. Never inserts. Returns true if renamed.
func renamePlaceholderChat(db sqlExecer, jid types.JID, name string) (bool, error) {
	name = strings.TrimSpace(name)
	if name == "" || isPlaceholderForRefresh(name, jid) {
		return false, nil
	}
	res, err := db.Exec(`UPDATE chats SET name = ? WHERE jid = ? AND `+placeholderNameSQL,
		name, jid.String(), jid.User, "Group "+jid.User)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func groupMetaRow(g *types.GroupInfo) chatMetaRow {
	row := chatMetaRow{JID: g.JID.ToNonAD().String(), ChatType: "group", Name: g.Name, Description: g.Topic}
	if g.IsParent {
		row.ChatType = "community"
	}
	if !g.LinkedParentJID.IsEmpty() {
		row.ParentJID = g.LinkedParentJID.ToNonAD().String()
	}
	return row
}

func newsletterMetaRow(n *types.NewsletterMetadata) chatMetaRow {
	return chatMetaRow{JID: n.ID.ToNonAD().String(), ChatType: "channel",
		Name: n.ThreadMeta.Name.Text, Description: n.ThreadMeta.Description.Text}
}

// ---- POST /api/chats/refresh ----

type chatRefreshResult struct {
	Success     bool `json:"success"`
	Groups      int  `json:"groups"`
	Communities int  `json:"communities"`
	Channels    int  `json:"channels"`
	Renamed     int  `json:"renamed"`
	Cached      bool `json:"cached"`
}

const chatRefreshInterval = 60 * time.Second

type chatRefresher struct {
	mu   sync.Mutex
	last time.Time
	res  chatRefreshResult
	now  func() time.Time
}

func (cr *chatRefresher) clock() time.Time {
	if cr.now != nil {
		return cr.now()
	}
	return time.Now()
}

func (cr *chatRefresher) serve(w http.ResponseWriter, r *http.Request, client *whatsmeow.Client, store *MessageStore) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if !cr.last.IsZero() && cr.clock().Sub(cr.last) < chatRefreshInterval {
		res := cr.res
		res.Cached = true
		writeLocalJSON(w, http.StatusOK, res)
		return
	}
	if !waClientReady(client) {
		writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
		return
	}
	res, err := refreshChats(r.Context(), client, store, cr.clock())
	if err != nil {
		writeLocalError(w, http.StatusInternalServerError, err.Error())
		return
	}
	cr.last, cr.res = cr.clock(), res
	fmt.Printf("← /api/chats/refresh groups=%d communities=%d channels=%d renamed=%d\n",
		res.Groups, res.Communities, res.Channels, res.Renamed)
	writeLocalJSON(w, http.StatusOK, res)
}

func refreshChats(ctx context.Context, client *whatsmeow.Client, store *MessageStore, now time.Time) (chatRefreshResult, error) {
	ctx, cancel := context.WithTimeout(ctx, liveCallTimeout)
	defer cancel()
	groups, err := waGetJoinedGroups(ctx, client)
	if err != nil {
		return chatRefreshResult{}, fmt.Errorf("failed to get joined groups: %v", err)
	}
	newsletters, nlErr := waGetSubscribedNewsletters(ctx, client)
	if nlErr != nil {
		// Channels are optional; still apply the group data.
		fmt.Printf("Warning: GetSubscribedNewsletters failed: %v\n", nlErr)
		newsletters = nil
	}

	res := chatRefreshResult{Success: true}
	tx, err := store.db.Begin()
	if err != nil {
		return chatRefreshResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	apply := func(jid types.JID, row chatMetaRow) error {
		if err := upsertChatMeta(tx, row, now); err != nil {
			return err
		}
		renamed, err := renamePlaceholderChat(tx, jid, row.Name)
		if err != nil {
			return err
		}
		if renamed {
			res.Renamed++
		}
		return nil
	}
	for _, g := range groups {
		if g == nil || g.JID.IsEmpty() {
			continue
		}
		row := groupMetaRow(g)
		if row.ChatType == "community" {
			res.Communities++
		} else {
			res.Groups++
		}
		if err := apply(g.JID.ToNonAD(), row); err != nil {
			return chatRefreshResult{}, err
		}
	}
	for _, n := range newsletters {
		if n == nil || n.ID.IsEmpty() {
			continue
		}
		res.Channels++
		if err := apply(n.ID.ToNonAD(), newsletterMetaRow(n)); err != nil {
			return chatRefreshResult{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return chatRefreshResult{}, err
	}
	return res, nil
}
