package main

// Chat state for wa-desk: archive, pin and mute (chat_state table).
//
// Sources, all upserting into chat_state keyed by the phone-form JID that
// chats uses (LIDs are mapped through the LID store; unmapped LIDs are kept):
//
//   - Live app-state events events.Archive / events.Pin / events.Mute. Each one
//     upserts only its own field.
//   - whatsmeow's own chat settings table (whatsmeow_chat_settings in
//     whatsapp.db). whatsmeow writes it for EVERY archive/pin/mute mutation,
//     including full syncs, whereas it suppresses the events on a full sync
//     (Client.EmitAppStateEventsOnFullSync is false, and we keep it that way so
//     a full sync doesn't replay every other app-state event). After a full
//     sync of regular_low/regular_high (events.AppStateSyncComplete), on
//     connect, and at the end of POST /api/chats/resync-state, chat_state is
//     reconciled from that table. When a chat has both a LID row and a phone
//     row there, the LID row wins (WhatsApp indexes DMs by LID now).
//
// Endpoints:
//
//   - POST /api/chats/resync-state → {success, changed, cached}: full sync of
//     regular_low and regular_high, then reconcile. At most once per 5 min.
//   - POST /api/chat/archive {jid, archived}, /api/chat/pin {jid, pinned},
//     /api/chat/mute {jid, until} → {success, message}. Patches go out with the
//     LID form of a DM when one is known, matching how WhatsApp indexes them.
//
// muted_until is epoch seconds (whatsmeow's MuteEndTimestamp is milliseconds),
// -1 for forever, NULL when not muted. An expired mute keeps its past value.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// ---- whatsmeow seams (overridden in tests) ----

// waChatSetting is one row of whatsmeow_chat_settings.
type waChatSetting struct {
	ChatJID    string
	MutedUntil int64 // seconds; -1 forever; 0 not muted
	Pinned     bool
	Archived   bool
}

var (
	waFetchAppState = func(ctx context.Context, c *whatsmeow.Client, name appstate.WAPatchName, fullSync, onlyIfNotSynced bool) error {
		return c.FetchAppState(ctx, name, fullSync, onlyIfNotSynced)
	}
	waSendAppState = func(ctx context.Context, c *whatsmeow.Client, patch appstate.PatchInfo) error {
		return c.SendAppState(ctx, patch)
	}
	waLIDForPN = func(ctx context.Context, c *whatsmeow.Client, pn types.JID) (types.JID, error) {
		if c == nil || c.Store == nil || c.Store.LIDs == nil {
			return types.EmptyJID, nil
		}
		return c.Store.LIDs.GetLIDForPN(ctx, pn)
	}
	// waLoadChatSettings reads whatsmeow's chat settings for our device from
	// the read-only whatsapp.db handle.
	waLoadChatSettings = func(ctx context.Context, c *whatsmeow.Client, ms *MessageStore) ([]waChatSetting, error) {
		if ms == nil || ms.waDB == nil {
			return nil, errors.New("whatsmeow database is not available")
		}
		if c == nil || c.Store == nil || c.Store.ID == nil {
			return nil, errors.New("no logged-in device")
		}
		rows, err := ms.waDB.QueryContext(ctx,
			`SELECT chat_jid, muted_until, pinned, archived FROM whatsmeow_chat_settings WHERE our_jid = ?`,
			c.Store.ID.String())
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []waChatSetting
		for rows.Next() {
			var s waChatSetting
			if err := rows.Scan(&s.ChatJID, &s.MutedUntil, &s.Pinned, &s.Archived); err != nil {
				return nil, err
			}
			out = append(out, s)
		}
		return out, rows.Err()
	}
)

func ensureChatStateSchema(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS chat_state (
			jid TEXT PRIMARY KEY,
			archived INTEGER NOT NULL DEFAULT 0,
			pinned INTEGER NOT NULL DEFAULT 0,
			muted_until INTEGER,
			updated_at TIMESTAMP
		);
	`)
	return err
}

// ---- chat_state writes ----

type chatStateRow struct {
	Archived   bool
	Pinned     bool
	MutedUntil sql.NullInt64
}

func (store *MessageStore) setChatArchived(jid string, archived bool, now time.Time) error {
	if archived {
		// Archiving also unpins (appstate.BuildArchive / WhatsApp semantics).
		_, err := store.db.Exec(`
			INSERT INTO chat_state (jid, archived, pinned, updated_at) VALUES (?, 1, 0, ?)
			ON CONFLICT(jid) DO UPDATE SET archived = 1, pinned = 0, updated_at = excluded.updated_at`,
			jid, now.UTC())
		return err
	}
	_, err := store.db.Exec(`
		INSERT INTO chat_state (jid, archived, updated_at) VALUES (?, 0, ?)
		ON CONFLICT(jid) DO UPDATE SET archived = 0, updated_at = excluded.updated_at`,
		jid, now.UTC())
	return err
}

func (store *MessageStore) setChatPinned(jid string, pinned bool, now time.Time) error {
	_, err := store.db.Exec(`
		INSERT INTO chat_state (jid, pinned, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET pinned = excluded.pinned, updated_at = excluded.updated_at`,
		jid, pinned, now.UTC())
	return err
}

// setChatMutedUntil stores seconds (-1 forever); nil means not muted.
func (store *MessageStore) setChatMutedUntil(jid string, until *int64, now time.Time) error {
	_, err := store.db.Exec(`
		INSERT INTO chat_state (jid, muted_until, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET muted_until = excluded.muted_until, updated_at = excluded.updated_at`,
		jid, until, now.UTC())
	return err
}

func (store *MessageStore) loadChatState() (map[string]chatStateRow, error) {
	rows, err := store.db.Query(`SELECT jid, archived, pinned, muted_until FROM chat_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]chatStateRow{}
	for rows.Next() {
		var jid string
		var r chatStateRow
		if err := rows.Scan(&jid, &r.Archived, &r.Pinned, &r.MutedUntil); err != nil {
			return nil, err
		}
		out[jid] = r
	}
	return out, rows.Err()
}

// countChatStateChanges counts JIDs whose values differ; a missing row equals
// the default state (not archived, not pinned, not muted).
func countChatStateChanges(before, after map[string]chatStateRow) int {
	n := 0
	for jid, a := range after {
		if before[jid] != a {
			n++
		}
	}
	for jid, b := range before {
		if _, ok := after[jid]; !ok && b != (chatStateRow{}) {
			n++
		}
	}
	return n
}

// ---- JID mapping ----

// chatStateKey maps a chat JID to the phone form chats uses.
func chatStateKey(ctx context.Context, client *whatsmeow.Client, jid types.JID) types.JID {
	jid = jid.ToNonAD()
	if jid.Server != types.HiddenUserServer {
		return jid
	}
	if pn, err := waPNForLID(ctx, client, jid); err == nil && !pn.IsEmpty() {
		return pn.ToNonAD()
	}
	return jid
}

// appStateTarget returns the JID used as the app-state index for a chat: the
// LID for a DM when one is known, otherwise the JID itself.
func appStateTarget(ctx context.Context, client *whatsmeow.Client, jid types.JID) types.JID {
	if jid.Server != types.DefaultUserServer {
		return jid
	}
	if lid, err := waLIDForPN(ctx, client, jid); err == nil && !lid.IsEmpty() {
		return lid.ToNonAD()
	}
	return jid
}

// ---- events ----

// muteUntilSeconds converts a MuteAction to the stored value: nil when not
// muted, -1 when muted forever (negative, absent or zero end, or beyond
// whatsmeow's MutedForever), else the end in epoch seconds (whatsmeow's
// MuteEndTimestamp is in milliseconds).
func muteUntilSeconds(act *waSyncAction.MuteAction) *int64 {
	if !act.GetMuted() {
		return nil
	}
	end := act.GetMuteEndTimestamp()
	if end <= 0 || end >= store.MutedForever.UnixMilli() {
		return proto.Int64(-1)
	}
	return proto.Int64(end / 1000)
}

const chatStateEventTimeout = 10 * time.Second

// handleChatStateEvent stores archive/pin/mute app-state events (live and
// full-sync alike). Returns false for other event types.
func handleChatStateEvent(client *whatsmeow.Client, ms *MessageStore, evt any, logger waLog.Logger) bool {
	ctx, cancel := context.WithTimeout(context.Background(), chatStateEventTimeout)
	defer cancel()
	var err error
	var jid types.JID
	now := time.Now()
	switch v := evt.(type) {
	case *events.Archive:
		if v.JID.IsEmpty() {
			return true
		}
		jid = chatStateKey(ctx, client, v.JID)
		err = ms.setChatArchived(jid.String(), v.Action.GetArchived(), now)
	case *events.Pin:
		if v.JID.IsEmpty() {
			return true
		}
		jid = chatStateKey(ctx, client, v.JID)
		err = ms.setChatPinned(jid.String(), v.Action.GetPinned(), now)
	case *events.Mute:
		if v.JID.IsEmpty() {
			return true
		}
		jid = chatStateKey(ctx, client, v.JID)
		err = ms.setChatMutedUntil(jid.String(), muteUntilSeconds(v.Action), now)
	default:
		return false
	}
	if err != nil && logger != nil {
		logger.Warnf("Failed to store chat state %T for %s: %v", evt, jid, err)
	}
	return true
}

// ---- reconcile from whatsmeow's store ----

// reconcileChatState copies whatsmeow_chat_settings into chat_state in one
// short transaction, writing only rows whose values differ.
func reconcileChatState(ctx context.Context, client *whatsmeow.Client, ms *MessageStore) error {
	settings, err := waLoadChatSettings(ctx, client, ms)
	if err != nil {
		return err
	}
	type merged struct {
		row     chatStateRow
		fromLID bool
	}
	want := map[string]merged{}
	for _, s := range settings {
		raw, err := types.ParseJID(s.ChatJID)
		if err != nil || raw.User == "" {
			continue
		}
		key := chatStateKey(ctx, client, raw).String()
		fromLID := raw.Server == types.HiddenUserServer
		if prev, ok := want[key]; ok && prev.fromLID && !fromLID {
			continue // LID row wins over a phone row for the same chat
		}
		r := chatStateRow{Archived: s.Archived, Pinned: s.Pinned}
		if s.MutedUntil != 0 {
			r.MutedUntil = sql.NullInt64{Int64: s.MutedUntil, Valid: true}
		}
		want[key] = merged{r, fromLID}
	}
	current, err := ms.loadChatState()
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	tx, err := ms.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for jid, m := range want {
		if cur, ok := current[jid]; ok && cur == m.row {
			continue
		}
		if _, err := tx.Exec(`
			INSERT INTO chat_state (jid, archived, pinned, muted_until, updated_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET archived = excluded.archived, pinned = excluded.pinned,
				muted_until = excluded.muted_until, updated_at = excluded.updated_at`,
			jid, m.row.Archived, m.row.Pinned, m.row.MutedUntil, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// isChatStatePatch reports whether a sync-complete event covers archive/pin/mute.
func isChatStatePatch(name appstate.WAPatchName) bool {
	return name == appstate.WAPatchRegularLow || name == appstate.WAPatchRegularHigh
}

// reconcileChatStateAsync runs reconcileChatState off the event loop.
func reconcileChatStateAsync(client *whatsmeow.Client, ms *MessageStore, logger waLog.Logger, why string) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), liveCallTimeout)
		defer cancel()
		if err := reconcileChatState(ctx, client, ms); err != nil && logger != nil {
			logger.Warnf("Failed to reconcile chat_state (%s): %v", why, err)
		}
	}()
}

// ---- POST /api/chats/resync-state ----

type chatStateResyncResult struct {
	Success bool `json:"success"`
	Changed int  `json:"changed"`
	Cached  bool `json:"cached"`
}

const (
	chatStateResyncInterval = 5 * time.Minute
	chatStateResyncTimeout  = 2 * time.Minute
)

type chatStateResyncer struct {
	mu   sync.Mutex
	last time.Time
	res  chatStateResyncResult
	now  func() time.Time
}

func (cr *chatStateResyncer) clock() time.Time {
	if cr.now != nil {
		return cr.now()
	}
	return time.Now()
}

func (cr *chatStateResyncer) serve(w http.ResponseWriter, r *http.Request, client *whatsmeow.Client, ms *MessageStore) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if !cr.last.IsZero() && cr.clock().Sub(cr.last) < chatStateResyncInterval {
		res := cr.res
		res.Cached = true
		writeLocalJSON(w, http.StatusOK, res)
		return
	}
	if !waClientReady(client) {
		writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), chatStateResyncTimeout)
	defer cancel()
	before, err := ms.loadChatState()
	if err != nil {
		writeLocalError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, name := range []appstate.WAPatchName{appstate.WAPatchRegularLow, appstate.WAPatchRegularHigh} {
		if err := waFetchAppState(ctx, client, name, true, false); err != nil {
			writeLocalError(w, http.StatusBadGateway, fmt.Sprintf("app state %s sync failed: %v", name, err))
			return
		}
	}
	if err := reconcileChatState(ctx, client, ms); err != nil {
		writeLocalError(w, http.StatusInternalServerError, "failed to read chat settings: "+err.Error())
		return
	}
	after, err := ms.loadChatState()
	if err != nil {
		writeLocalError(w, http.StatusInternalServerError, err.Error())
		return
	}
	res := chatStateResyncResult{Success: true, Changed: countChatStateChanges(before, after)}
	cr.last, cr.res = cr.clock(), res
	// Call history lives in app state too (calllog_local.go); backfill it in
	// the background so this response isn't delayed.
	if client != nil {
		callLogResyncer.runAsync(client, ms)
	}
	fmt.Printf("← /api/chats/resync-state changed=%d rows=%d\n", res.Changed, len(after))
	writeLocalJSON(w, http.StatusOK, res)
}

// ---- POST /api/chat/{archive,pin,mute} ----

type chatStateRequest struct {
	JID      string          `json:"jid"`
	Archived *bool           `json:"archived"`
	Pinned   *bool           `json:"pinned"`
	Until    json.RawMessage `json:"until"`
}

// parseChatStateJID accepts DM (phone or LID) and group JIDs.
func parseChatStateJID(raw string) (types.JID, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.EmptyJID, errors.New("jid is required")
	}
	jid, err := types.ParseJID(raw)
	if err != nil || jid.User == "" || !strings.Contains(raw, "@") ||
		(!isUserServer(jid.Server) && jid.Server != types.GroupServer) {
		return types.EmptyJID, errors.New("invalid jid")
	}
	return jid.ToNonAD(), nil
}

// lastMessageRef returns the newest stored message of a chat for
// BuildArchive's message range; zero values when the chat has none.
func (store *MessageStore) lastMessageRef(chatJID string, remote types.JID) (time.Time, *waCommon.MessageKey, error) {
	var id, sender sql.NullString
	var fromMe sql.NullBool
	var rawTS any
	err := store.db.QueryRow(
		`SELECT id, is_from_me, sender, timestamp FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT 1`,
		chatJID).Scan(&id, &fromMe, &sender, &rawTS)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil, nil
	} else if err != nil {
		return time.Time{}, nil, err
	}
	ts := anchorTime(rawTS)
	if !id.Valid || id.String == "" {
		return ts, nil, nil
	}
	key := &waCommon.MessageKey{
		RemoteJID: proto.String(remote.String()),
		FromMe:    proto.Bool(fromMe.Bool),
		ID:        proto.String(id.String),
	}
	if remote.Server == types.GroupServer && !fromMe.Bool && sender.String != "" {
		participant := sender.String
		if !strings.Contains(participant, "@") {
			participant += "@" + types.DefaultUserServer
		}
		key.Participant = proto.String(participant)
	}
	return ts, key, nil
}

func registerChatStateEndpoints(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, ms *MessageStore) {
	resyncer := &chatStateResyncer{}
	mux.HandleFunc("/api/chats/resync-state", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		resyncer.serve(w, r, client, ms)
	}))
	mux.HandleFunc("/api/chat/archive", auth(chatStateHandler(client, ms, "archive")))
	mux.HandleFunc("/api/chat/pin", auth(chatStateHandler(client, ms, "pin")))
	mux.HandleFunc("/api/chat/mute", auth(chatStateHandler(client, ms, "mute")))
}

func chatStateHandler(client *whatsmeow.Client, ms *MessageStore, kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req chatStateRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
			writeLocalError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		jid, err := parseChatStateJID(req.JID)
		if err != nil {
			writeLocalError(w, http.StatusBadRequest, err.Error())
			return
		}
		// Validate the value before touching the network.
		var muteUntil *int64
		switch kind {
		case "archive":
			if req.Archived == nil {
				writeLocalError(w, http.StatusBadRequest, "archived (bool) is required")
				return
			}
		case "pin":
			if req.Pinned == nil {
				writeLocalError(w, http.StatusBadRequest, "pinned (bool) is required")
				return
			}
		case "mute":
			raw := strings.TrimSpace(string(req.Until))
			if raw == "" {
				writeLocalError(w, http.StatusBadRequest, "until is required (epoch seconds, -1 forever, null to unmute)")
				return
			}
			if raw != "null" {
				var v int64
				if err := json.Unmarshal(req.Until, &v); err != nil {
					writeLocalError(w, http.StatusBadRequest, "until must be an integer or null")
					return
				}
				if v != -1 && v <= time.Now().Unix() {
					writeLocalError(w, http.StatusBadRequest, "until must be in the future, -1 or null")
					return
				}
				if v != -1 && v >= store.MutedForever.Unix() {
					v = -1
				}
				muteUntil = &v
			}
		}
		if !waClientReady(client) {
			writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), liveCallTimeout)
		defer cancel()
		key := chatStateKey(ctx, client, jid)
		target := appStateTarget(ctx, client, key)

		var patch appstate.PatchInfo
		var msg string
		switch kind {
		case "archive":
			ts, msgKey, err := ms.lastMessageRef(key.String(), target)
			if err != nil {
				writeLocalError(w, http.StatusInternalServerError, "failed to read last message: "+err.Error())
				return
			}
			patch = appstate.BuildArchive(target, *req.Archived, ts, msgKey)
			msg = map[bool]string{true: "chat archived", false: "chat unarchived"}[*req.Archived]
		case "pin":
			patch = appstate.BuildPin(target, *req.Pinned)
			msg = map[bool]string{true: "chat pinned", false: "chat unpinned"}[*req.Pinned]
		case "mute":
			if muteUntil == nil {
				patch = appstate.BuildMuteAbs(target, false, nil)
				msg = "chat unmuted"
			} else if *muteUntil == -1 {
				patch = appstate.BuildMuteAbs(target, true, nil) // MuteEndTimestamp -1
				msg = "chat muted forever"
			} else {
				patch = appstate.BuildMuteAbs(target, true, proto.Int64(*muteUntil*1000))
				msg = "chat muted"
			}
		}
		if err := waSendAppState(ctx, client, patch); err != nil {
			writeLocalError(w, http.StatusBadGateway, kind+" failed: "+err.Error())
			return
		}
		now := time.Now()
		switch kind {
		case "archive":
			err = ms.setChatArchived(key.String(), *req.Archived, now)
		case "pin":
			err = ms.setChatPinned(key.String(), *req.Pinned, now)
		case "mute":
			err = ms.setChatMutedUntil(key.String(), muteUntil, now)
		}
		if err != nil {
			writeLocalJSON(w, http.StatusOK, SendMessageResponse{Success: true, Message: msg + " (failed to update chat_state: " + err.Error() + ")"})
			return
		}
		writeLocalJSON(w, http.StatusOK, SendMessageResponse{Success: true, Message: msg})
	}
}
