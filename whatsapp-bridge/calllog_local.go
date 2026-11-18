package main

// Call history backfill for wa-desk.
//
// Live call events (calls_local.go, main.go) only see calls that ring while
// the bridge is connected, and never outgoing calls placed from the phone.
// This file fills the same `calls` table from the three places WhatsApp keeps
// call history:
//
//  1. App state: mutations with index "call_log" carry a
//     SyncActionValue.CallLogAction.CallLogRecord. Incremental patches reach
//     us live as *events.AppState. Full syncs don't emit events (we keep
//     Client.EmitAppStateEventsOnFullSync false), so POST /api/calls/resync
//     replays every collection read-only: it downloads the snapshot and patches
//     and decodes them with a private appstate.Processor whose version/MAC
//     store is in memory, so whatsmeow's own app-state state is never touched.
//  2. HistorySync.CallLogRecords (same CallLogRecord type).
//  3. Messages: waE2E.CallLogMessage, and the history-sync stubs
//     CALL_MISSED_* / SILENCED_UNKNOWN_CALLER_*. Neither carries a call ID,
//     so these rows get call_id "msg:<message id>" and are dropped when a row
//     with a real call ID exists for the same chat within callDedupWindow.
//
// Upsert rules (mergeCallRow): a row is found by call_id (any chat_jid, since
// live rows may be keyed by a LID). A live row that is still 'in_progress'
// takes the record's final result, duration and end time; a final row only
// gets NULL/empty columns filled. LID chat_jid/from_jid are replaced by the
// phone form. `reason` of a backfilled row is "<source>:<outcome>", e.g.
// "app_state:cancelled", so the provenance stays visible. Writes go out in
// short transactions of at most callBatchSize rows.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waServerSync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	callSourceAppState = "app_state"
	callSourceHistory  = "history_sync"
	callSourceMessage  = "message"
	callSourceStub     = "stub"

	syntheticCallPrefix = "msg:"
	callDedupWindow     = 120 * time.Second
	callBatchSize       = 100
)

// callLogRow is one `calls` row.
type callLogRow struct {
	CallID    string
	ChatJID   string
	FromJID   string
	Timestamp time.Time
	IsFromMe  bool
	CallType  string // voice | video
	IsGroup   bool
	Result    string // in_progress | answered | ended | missed | rejected
	Duration  sql.NullInt64
	EndedAt   sql.NullTime
	Reason    sql.NullString
}

func (r callLogRow) synthetic() bool { return strings.HasPrefix(r.CallID, syntheticCallPrefix) }

// callJIDs normalizes JIDs to the phone form the rest of the bridge uses.
type callJIDs struct {
	own  types.JID // our phone JID (non-AD); empty when unknown
	norm func(types.JID) types.JID
}

func newCallJIDs(ctx context.Context, client *whatsmeow.Client) callJIDs {
	cj := callJIDs{norm: func(j types.JID) types.JID { return chatStateKey(ctx, client, j) }}
	if client != nil && client.Store != nil && client.Store.ID != nil {
		cj.own = client.Store.ID.ToNonAD()
	}
	return cj
}

// parse returns the normalized form of raw, or EmptyJID.
func (cj callJIDs) parse(raw string) types.JID {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.EmptyJID
	}
	j, err := types.ParseJID(raw)
	if err != nil || j.User == "" {
		return types.EmptyJID
	}
	if j.Server == types.GroupServer {
		return j.ToNonAD()
	}
	return cj.norm(j.ToNonAD())
}

func (cj callJIDs) isOwn(j types.JID) bool {
	return !cj.own.IsEmpty() && j.User == cj.own.User && j.Server == cj.own.Server
}

// ---- mapping ----

// callRecordResult maps a CallLogRecord outcome to the bridge's result
// values. ok=false for records that are not finished calls (ongoing,
// upcoming scheduled calls): live events cover those.
func callRecordResult(r waSyncAction.CallLogRecord_CallResult) (result, outcome string, ok bool) {
	outcome = strings.ToLower(r.String())
	switch r {
	case waSyncAction.CallLogRecord_CONNECTED, waSyncAction.CallLogRecord_ACCEPTEDELSEWHERE:
		return "ended", outcome, true
	case waSyncAction.CallLogRecord_REJECTED:
		return "rejected", outcome, true
	case waSyncAction.CallLogRecord_MISSED, waSyncAction.CallLogRecord_CANCELLED,
		waSyncAction.CallLogRecord_UNAVAILABLE, waSyncAction.CallLogRecord_FAILED,
		waSyncAction.CallLogRecord_ABANDONED, waSyncAction.CallLogRecord_INVALID:
		return "missed", outcome, true
	default: // ONGOING, UPCOMING
		return "", outcome, false
	}
}

func callMessageResult(o waE2E.CallLogMessage_CallOutcome) (result, outcome string, ok bool) {
	outcome = strings.ToLower(o.String())
	switch o {
	case waE2E.CallLogMessage_CONNECTED, waE2E.CallLogMessage_ACCEPTED_ELSEWHERE:
		return "ended", outcome, true
	case waE2E.CallLogMessage_REJECTED:
		return "rejected", outcome, true
	case waE2E.CallLogMessage_MISSED, waE2E.CallLogMessage_FAILED,
		waE2E.CallLogMessage_SILENCED_BY_DND, waE2E.CallLogMessage_SILENCED_UNKNOWN_CALLER:
		return "missed", outcome, true
	default: // ONGOING
		return "", outcome, false
	}
}

// unixAuto reads an epoch value that may be seconds or milliseconds.
func unixAuto(v int64) time.Time {
	if v > 100_000_000_000 { // > year 5138 in seconds: must be milliseconds
		return time.UnixMilli(v)
	}
	return time.Unix(v, 0)
}

func finishCallRow(row *callLogRow, durationSec int64, source, outcome string) {
	if durationSec < 0 {
		durationSec = 0
	}
	if row.Result != "ended" {
		durationSec = 0
	}
	row.Duration = sql.NullInt64{Int64: durationSec, Valid: true}
	row.EndedAt = sql.NullTime{Time: row.Timestamp.Add(time.Duration(durationSec) * time.Second), Valid: true}
	row.Reason = sql.NullString{String: source + ":" + outcome, Valid: true}
}

// callRecordRow maps an app-state or history-sync CallLogRecord to a row.
// indexPeer is the chat JID from the app-state index (may be empty).
func callRecordRow(rec *waSyncAction.CallLogRecord, cj callJIDs, indexPeer, source string) (callLogRow, bool) {
	if rec == nil || strings.TrimSpace(rec.GetCallID()) == "" || rec.GetStartTime() <= 0 {
		return callLogRow{}, false
	}
	result, outcome, ok := callRecordResult(rec.GetCallResult())
	if !ok {
		return callLogRow{}, false
	}
	// Seen in practice: multi-party calls that went on for minutes carry an
	// overall INVALID (or, outgoing, MISSED) result while participants report
	// CONNECTED. Trust the participants then.
	if result != "ended" && rec.GetDuration() > 0 &&
		(!rec.GetIsIncoming() || rec.GetCallResult() == waSyncAction.CallLogRecord_INVALID) {
		for _, p := range rec.GetParticipants() {
			if p.CallResult != nil && p.GetCallResult() == waSyncAction.CallLogRecord_CONNECTED {
				result = "ended"
				break
			}
		}
	}
	row := callLogRow{
		CallID:    strings.TrimSpace(rec.GetCallID()),
		Timestamp: unixAuto(rec.GetStartTime()),
		IsFromMe:  !rec.GetIsIncoming(),
		CallType:  "voice",
		Result:    result,
	}
	if rec.GetIsVideo() {
		row.CallType = "video"
	}
	// Seen in practice: callCreatorJID is our own JID even on incoming
	// records, and participants list only the other parties.
	creator := cj.parse(rec.GetCallCreatorJID())
	if cj.isOwn(creator) {
		creator = types.EmptyJID
	}
	group := cj.parse(rec.GetGroupJID())
	var peers []types.JID
	for _, p := range rec.GetParticipants() {
		if j := cj.parse(p.GetUserJID()); !j.IsEmpty() && !cj.isOwn(j) {
			peers = append(peers, j)
		}
	}
	if j := cj.parse(indexPeer); !j.IsEmpty() && !cj.isOwn(j) && j.Server != types.GroupServer {
		peers = append(peers, j)
	}
	row.IsGroup = !group.IsEmpty() || len(peers) > 1

	switch {
	case !group.IsEmpty():
		row.ChatJID = group.String()
	case !row.IsFromMe && !creator.IsEmpty():
		row.ChatJID = creator.String()
	case len(peers) > 0:
		row.ChatJID = peers[0].String()
	default:
		return callLogRow{}, false // incoming record without any peer
	}
	switch {
	case row.IsFromMe:
		row.FromJID = cj.own.String()
		if cj.own.IsEmpty() {
			row.FromJID = ""
		}
	case !creator.IsEmpty():
		row.FromJID = creator.String()
	case !row.IsGroup:
		row.FromJID = row.ChatJID
	}
	if rec.GetIsDndMode() || rec.GetSilenceReason() != waSyncAction.CallLogRecord_NONE {
		if row.Result == "missed" {
			outcome = "silenced"
		}
	}
	finishCallRow(&row, rec.GetDuration(), source, outcome)
	return row, true
}

// callMessageRow maps a CallLogMessage found in a chat message.
func callMessageRow(cl *waE2E.CallLogMessage, msgID string, chat, sender types.JID, isFromMe bool, ts time.Time, cj callJIDs) (callLogRow, bool) {
	if cl == nil || msgID == "" || chat.IsEmpty() || ts.IsZero() {
		return callLogRow{}, false
	}
	result, outcome, ok := callMessageResult(cl.GetCallOutcome())
	if !ok {
		return callLogRow{}, false
	}
	row := callLogRow{
		CallID:    syntheticCallPrefix + msgID,
		ChatJID:   chat.String(),
		Timestamp: ts,
		IsFromMe:  isFromMe,
		CallType:  "voice",
		IsGroup:   chat.Server == types.GroupServer || len(cl.GetParticipants()) > 1,
		Result:    result,
	}
	if cl.GetIsVideo() {
		row.CallType = "video"
	}
	switch {
	case isFromMe && !cj.own.IsEmpty():
		row.FromJID = cj.own.String()
	case !sender.IsEmpty():
		row.FromJID = sender.String()
	case chat.Server != types.GroupServer:
		row.FromJID = chat.String()
	}
	finishCallRow(&row, cl.GetDurationSecs(), callSourceMessage, outcome)
	return row, true
}

// stubCallRow maps a history-sync missed-call stub.
func stubCallRow(stub waWeb.WebMessageInfo_StubType, msgID string, chat, sender types.JID, ts time.Time) (callLogRow, bool) {
	var video, group bool
	outcome := "missed"
	switch stub {
	case waWeb.WebMessageInfo_CALL_MISSED_VOICE:
	case waWeb.WebMessageInfo_CALL_MISSED_VIDEO:
		video = true
	case waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:
		group = true
	case waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:
		video, group = true, true
	case waWeb.WebMessageInfo_SILENCED_UNKNOWN_CALLER_AUDIO:
		outcome = "silenced"
	case waWeb.WebMessageInfo_SILENCED_UNKNOWN_CALLER_VIDEO:
		video, outcome = true, "silenced"
	default:
		return callLogRow{}, false
	}
	if msgID == "" || chat.IsEmpty() || ts.IsZero() {
		return callLogRow{}, false
	}
	row := callLogRow{
		CallID:    syntheticCallPrefix + msgID,
		ChatJID:   chat.String(),
		Timestamp: ts,
		CallType:  "voice",
		IsGroup:   group || chat.Server == types.GroupServer,
		Result:    "missed",
	}
	if video {
		row.CallType = "video"
	}
	switch {
	case !sender.IsEmpty():
		row.FromJID = sender.String()
	case chat.Server != types.GroupServer:
		row.FromJID = chat.String()
	}
	finishCallRow(&row, 0, callSourceStub, outcome)
	return row, true
}

// ---- merge / upsert ----

func isLIDString(s string) bool { return strings.HasSuffix(s, "@"+types.HiddenUserServer) }

// mergeCallRow combines an existing row with backfilled data. Live data wins:
// only an 'in_progress' row takes the new result/duration/end; otherwise only
// missing values are filled, and LID JIDs are replaced by phone JIDs.
func mergeCallRow(cur, in callLogRow) (callLogRow, bool) {
	out := cur
	if cur.Result == "in_progress" && in.Result != "" && in.Result != "in_progress" {
		out.Result = in.Result
		out.Duration = in.Duration
		out.EndedAt = in.EndedAt
		if !cur.Reason.Valid || cur.Reason.String == "" {
			out.Reason = in.Reason
		}
	} else {
		if !cur.Duration.Valid {
			out.Duration = in.Duration
		}
		if !cur.EndedAt.Valid {
			out.EndedAt = in.EndedAt
		}
		if !cur.Reason.Valid || cur.Reason.String == "" {
			out.Reason = in.Reason
		}
	}
	if (out.FromJID == "" || isLIDString(out.FromJID)) && in.FromJID != "" && !isLIDString(in.FromJID) {
		out.FromJID = in.FromJID
	}
	if isLIDString(out.ChatJID) && in.ChatJID != "" && !isLIDString(in.ChatJID) {
		out.ChatJID = in.ChatJID
	}
	if out.CallType == "" {
		out.CallType = in.CallType
	}
	if !out.IsGroup && in.IsGroup {
		out.IsGroup = true
	}
	if out.Timestamp.IsZero() {
		out.Timestamp = in.Timestamp
	}
	changed := out.Result != cur.Result || out.Duration != cur.Duration ||
		out.EndedAt.Valid != cur.EndedAt.Valid || !out.EndedAt.Time.Equal(cur.EndedAt.Time) ||
		out.Reason != cur.Reason || out.FromJID != cur.FromJID || out.ChatJID != cur.ChatJID ||
		out.CallType != cur.CallType || out.IsGroup != cur.IsGroup || !out.Timestamp.Equal(cur.Timestamp)
	return out, changed
}

type callUpsertStats struct {
	Inserted  int `json:"inserted"`
	Updated   int `json:"updated"`
	Unchanged int `json:"unchanged"`
	Replaced  int `json:"replaced_synthetic"`
}

func (s *callUpsertStats) add(o callUpsertStats) {
	s.Inserted += o.Inserted
	s.Updated += o.Updated
	s.Unchanged += o.Unchanged
	s.Replaced += o.Replaced
}

const callRowCols = `call_id, chat_jid, COALESCE(from_jid, ''), timestamp, COALESCE(is_from_me, 0),
	COALESCE(call_type, ''), COALESCE(is_group, 0), COALESCE(result, ''), duration_sec, ended_at, reason`

func scanCallRow(sc interface{ Scan(...any) error }) (callLogRow, error) {
	var r callLogRow
	var ts sql.NullTime
	err := sc.Scan(&r.CallID, &r.ChatJID, &r.FromJID, &ts, &r.IsFromMe, &r.CallType, &r.IsGroup,
		&r.Result, &r.Duration, &r.EndedAt, &r.Reason)
	r.Timestamp = ts.Time
	return r, err
}

// upsertCallRows writes rows in short transactions of at most callBatchSize.
func (store *MessageStore) upsertCallRows(rows []callLogRow) (callUpsertStats, error) {
	var total callUpsertStats
	for start := 0; start < len(rows); start += callBatchSize {
		end := min(start+callBatchSize, len(rows))
		st, err := store.upsertCallBatch(rows[start:end])
		if err != nil {
			return total, err
		}
		total.add(st)
	}
	return total, nil
}

func (store *MessageStore) upsertCallBatch(rows []callLogRow) (st callUpsertStats, err error) {
	tx, err := store.db.Begin()
	if err != nil {
		return st, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	for _, in := range rows {
		var s callUpsertStats
		if s, err = upsertCallTx(tx, in); err != nil {
			return st, fmt.Errorf("call %s: %w", in.CallID, err)
		}
		st.add(s)
	}
	return st, tx.Commit()
}

func upsertCallTx(tx *sql.Tx, in callLogRow) (callUpsertStats, error) {
	var st callUpsertStats
	existing, err := queryCallRows(tx, `SELECT `+callRowCols+` FROM calls WHERE call_id = ?`, in.CallID)
	if err != nil {
		return st, err
	}
	if len(existing) > 0 {
		cur := existing[0]
		out, changed := mergeCallRow(cur, in)
		if len(existing) > 1 {
			out.ChatJID = cur.ChatJID // don't collide with the other row's key
		}
		if !changed {
			st.Unchanged++
			return st, nil
		}
		_, err = tx.Exec(`UPDATE calls SET chat_jid = ?, from_jid = ?, timestamp = ?, call_type = ?, is_group = ?,
				result = ?, duration_sec = ?, ended_at = ?, reason = ?
			WHERE call_id = ? AND chat_jid = ?`,
			out.ChatJID, out.FromJID, out.Timestamp, out.CallType, out.IsGroup,
			out.Result, out.Duration, out.EndedAt, out.Reason, cur.CallID, cur.ChatJID)
		if err == nil {
			st.Updated++
		}
		return st, err
	}
	// Synthetic rows (no call ID) yield to any call of the same chat close in time.
	near, err := queryCallRows(tx, `SELECT `+callRowCols+` FROM calls
		WHERE chat_jid = ? AND ABS(julianday(timestamp) - julianday(?)) * 86400 <= ?`,
		in.ChatJID, in.Timestamp, callDedupWindow.Seconds())
	if err != nil {
		return st, err
	}
	if in.synthetic() {
		if len(near) > 0 {
			st.Unchanged++
			return st, nil
		}
	} else {
		for _, n := range near {
			if !n.synthetic() {
				continue
			}
			if _, err := tx.Exec(`DELETE FROM calls WHERE call_id = ? AND chat_jid = ?`, n.CallID, n.ChatJID); err != nil {
				return st, err
			}
			st.Replaced++
		}
	}
	_, err = tx.Exec(`INSERT INTO calls
		(call_id, chat_jid, from_jid, timestamp, is_from_me, call_type, is_group, result, duration_sec, ended_at, reason)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		in.CallID, in.ChatJID, in.FromJID, in.Timestamp, in.IsFromMe, in.CallType, in.IsGroup,
		in.Result, in.Duration, in.EndedAt, in.Reason)
	if err == nil {
		st.Inserted++
	}
	return st, err
}

func queryCallRows(tx *sql.Tx, query string, args ...any) ([]callLogRow, error) {
	rs, err := tx.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []callLogRow
	for rs.Next() {
		r, err := scanCallRow(rs)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rs.Err()
}

// ---- app state ----

// callLogIndexPeer returns the chat part of a call_log index, if any.
// The index layout isn't documented; any element that parses as a user or
// group JID is taken.
func callLogIndexPeer(index []string) string {
	for _, s := range index[1:] {
		if j, err := types.ParseJID(s); err == nil && j.User != "" && strings.Contains(s, "@") {
			return s
		}
	}
	return ""
}

// handleCallLogAppState stores a live call_log app-state mutation. Returns
// false for other indexes.
func handleCallLogAppState(client *whatsmeow.Client, ms *MessageStore, evt *events.AppState, logger waLog.Logger) bool {
	if evt == nil || len(evt.Index) == 0 || evt.Index[0] != appstate.IndexCallLog {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), chatStateEventTimeout)
	defer cancel()
	row, ok := callRecordRow(evt.SyncActionValue.GetCallLogAction().GetCallLogRecord(), newCallJIDs(ctx, client), callLogIndexPeer(evt.Index), callSourceAppState)
	if !ok {
		return true
	}
	if _, err := ms.upsertCallRows([]callLogRow{row}); err != nil && logger != nil {
		logger.Warnf("Failed to store call_log app state for %s: %v", row.CallID, err)
	}
	return true
}

// memAppState is a throwaway AppStateStore so a read-only replay never
// touches whatsmeow's real app-state versions and MACs.
type memAppState struct {
	mu   sync.Mutex
	macs map[string][]byte
}

func newMemAppState() *memAppState { return &memAppState{macs: map[string][]byte{}} }

func (m *memAppState) PutAppStateVersion(context.Context, string, uint64, [128]byte) error {
	return nil
}
func (m *memAppState) GetAppStateVersion(context.Context, string) (uint64, [128]byte, error) {
	return 0, [128]byte{}, nil
}
func (m *memAppState) DeleteAppStateVersion(context.Context, string) error { return nil }
func (m *memAppState) PutAppStateMutationMACs(_ context.Context, name string, _ uint64, muts []store.AppStateMutationMAC) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, x := range muts {
		m.macs[name+"\x00"+string(x.IndexMAC)] = x.ValueMAC
	}
	return nil
}
func (m *memAppState) DeleteAppStateMutationMACs(_ context.Context, name string, indexMACs [][]byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, x := range indexMACs {
		delete(m.macs, name+"\x00"+string(x))
	}
	return nil
}
func (m *memAppState) GetAppStateMutationMAC(_ context.Context, name string, indexMAC []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.macs[name+"\x00"+string(indexMAC)], nil
}

// appStateCallLogScan summarizes one collection of the read-only replay.
type appStateCallLogScan struct {
	Name      string `json:"name"`
	Version   uint64 `json:"version"`
	Mutations int    `json:"mutations"`
	CallLog   int    `json:"call_log"`
	Removed   int    `json:"call_log_removed"`
	Deleted   int    `json:"delete_individual_call_log"`
	Error     string `json:"error,omitempty"`
}

// waFetchAppStatePatches is the read-only patch download (seam for tests).
var waFetchAppStatePatches = func(ctx context.Context, c *whatsmeow.Client, name appstate.WAPatchName, fromVersion uint64, snapshot bool) (*appstate.PatchList, error) {
	return c.DangerousInternals().FetchAppStatePatches(ctx, name, fromVersion, snapshot)
}

// replayAppStateCallLog downloads and decodes every collection without
// storing anything in whatsapp.db and returns the call_log SET mutations.
func replayAppStateCallLog(ctx context.Context, client *whatsmeow.Client, logger waLog.Logger) ([]appstate.Mutation, []appStateCallLogScan) {
	if logger == nil {
		logger = waLog.Noop
	}
	dev := &store.Device{AppStateKeys: client.Store.AppStateKeys, AppState: newMemAppState()}
	proc := appstate.NewProcessor(dev, logger)
	var out []appstate.Mutation
	var scans []appStateCallLogScan
	for _, name := range appstate.AllPatchNames {
		sc := appStateCallLogScan{Name: string(name)}
		state := appstate.HashState{}
		snapshot, more := true, true
		for more {
			patches, err := waFetchAppStatePatches(ctx, client, name, state.Version, snapshot)
			if err != nil {
				sc.Error = err.Error()
				break
			}
			snapshot, more = false, patches.HasMorePatches
			muts, newState, err := proc.DecodePatches(ctx, patches, state, false)
			if err != nil {
				sc.Error = err.Error()
				break
			}
			state = newState
			for _, m := range muts {
				sc.Mutations++
				if len(m.Index) == 0 {
					continue
				}
				switch m.Index[0] {
				case appstate.IndexCallLog:
					if m.Operation == waServerSync.SyncdMutation_SET {
						sc.CallLog++
						out = append(out, m)
					} else {
						sc.Removed++
					}
				case appstate.IndexDeleteIndividualCallLog:
					sc.Deleted++
				}
			}
		}
		sc.Version = state.Version
		scans = append(scans, sc)
	}
	return out, scans
}

// ---- history sync and messages ----

// historyCallRows collects call rows from a history sync blob: CallLogRecords
// plus CallLogMessages and missed-call stubs in conversations.
func historyCallRows(ctx context.Context, client *whatsmeow.Client, data *waHistorySync.HistorySync) (recs, msgs []callLogRow) {
	if data == nil {
		return nil, nil
	}
	cj := newCallJIDs(ctx, client)
	for _, rec := range data.GetCallLogRecords() {
		if row, ok := callRecordRow(rec, cj, "", callSourceHistory); ok {
			recs = append(recs, row)
		}
	}
	for _, conv := range data.GetConversations() {
		chat := cj.parse(conv.GetID())
		if chat.IsEmpty() {
			continue
		}
		for _, hm := range conv.GetMessages() {
			wmi := hm.GetMessage()
			if wmi == nil || wmi.GetMessageTimestamp() == 0 {
				continue
			}
			key := wmi.GetKey()
			ts := time.Unix(int64(wmi.GetMessageTimestamp()), 0)
			var sender types.JID
			if chat.Server == types.GroupServer {
				p := wmi.GetParticipant()
				if p == "" {
					p = key.GetParticipant()
				}
				sender = cj.parse(p)
			}
			if cl := wmi.GetMessage().GetCallLogMesssage(); cl != nil {
				if row, ok := callMessageRow(cl, key.GetID(), chat, sender, key.GetFromMe(), ts, cj); ok {
					msgs = append(msgs, row)
				}
				continue
			}
			if row, ok := stubCallRow(wmi.GetMessageStubType(), key.GetID(), chat, sender, ts); ok {
				msgs = append(msgs, row)
			}
		}
	}
	return recs, msgs
}

// storeHistoryCalls is called for every history sync. Records with real call
// IDs go first so synthetic message rows can yield to them.
func storeHistoryCalls(client *whatsmeow.Client, ms *MessageStore, data *waHistorySync.HistorySync, logger waLog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), liveCallTimeout)
	defer cancel()
	recs, msgs := historyCallRows(ctx, client, data)
	if len(recs)+len(msgs) == 0 {
		return
	}
	st, err := ms.upsertCallRows(append(recs, msgs...))
	if err != nil {
		logger.Warnf("Failed to store history sync calls: %v", err)
		return
	}
	logger.Infof("History sync calls: records=%d message_rows=%d inserted=%d updated=%d",
		len(recs), len(msgs), st.Inserted, st.Updated)
}

// storeMessageCallLog stores a live CallLogMessage. chat is the resolved chat.
func storeMessageCallLog(client *whatsmeow.Client, ms *MessageStore, msg *events.Message, chat types.JID, logger waLog.Logger) {
	cl := msg.Message.GetCallLogMesssage()
	if cl == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), chatStateEventTimeout)
	defer cancel()
	cj := newCallJIDs(ctx, client)
	var sender types.JID
	if !msg.Info.Sender.IsEmpty() {
		sender = cj.norm(msg.Info.Sender.ToNonAD())
	}
	row, ok := callMessageRow(cl, msg.Info.ID, chat, sender, msg.Info.IsFromMe, msg.Info.Timestamp, cj)
	if !ok {
		return
	}
	if _, err := ms.upsertCallRows([]callLogRow{row}); err != nil {
		logger.Warnf("Failed to store call log message %s: %v", msg.Info.ID, err)
	}
}

// ---- POST /api/calls/resync ----

type callResyncResult struct {
	Success     bool                  `json:"success"`
	Cached      bool                  `json:"cached"`
	Collections []appStateCallLogScan `json:"collections"`
	Records     int                   `json:"records"`
	Skipped     map[string]int        `json:"skipped"`
	callUpsertStats
	Debug []callLogDebug `json:"debug,omitempty"`
}

// callLogDebug is a compact view of one call_log mutation (?debug=1).
type callLogDebug struct {
	Index        []string `json:"index"`
	Result       string   `json:"result"`
	Incoming     *bool    `json:"incoming"`
	Creator      string   `json:"creator"`
	Group        string   `json:"group,omitempty"`
	Participants []string `json:"participants,omitempty"`
	Start        int64    `json:"start"`
	Duration     int64    `json:"duration"`
	CallType     string   `json:"call_type"`
	Stored       bool     `json:"stored"`
}

func newCallLogDebug(m appstate.Mutation, stored bool) callLogDebug {
	r := m.Action.GetCallLogAction().GetCallLogRecord()
	d := callLogDebug{Index: m.Index, Result: r.GetCallResult().String(), Incoming: r.IsIncoming,
		Creator: r.GetCallCreatorJID(), Group: r.GetGroupJID(), Start: r.GetStartTime(),
		Duration: r.GetDuration(), CallType: r.GetCallType().String(), Stored: stored}
	for _, p := range r.GetParticipants() {
		d.Participants = append(d.Participants, p.GetUserJID()+"/"+p.GetCallResult().String())
	}
	return d
}

// callSkipReason names why a record produced no row.
func callSkipReason(r *waSyncAction.CallLogRecord) string {
	if r == nil {
		return "empty"
	}
	if _, outcome, ok := callRecordResult(r.GetCallResult()); !ok {
		return outcome
	}
	if r.GetCallID() == "" || r.GetStartTime() <= 0 {
		return "no_id_or_time"
	}
	return "no_chat"
}

const callResyncInterval = 5 * time.Minute

type callResyncer struct {
	mu   sync.Mutex
	last time.Time
	res  callResyncResult
}

var errCallResyncNotReady = errors.New(notConnectedMessage)

// run replays app state and upserts call_log records; cached for 5 minutes.
func (cr *callResyncer) run(ctx context.Context, client *whatsmeow.Client, ms *MessageStore, logger waLog.Logger, debug bool) (callResyncResult, error) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if !debug && !cr.last.IsZero() && time.Since(cr.last) < callResyncInterval {
		res := cr.res
		res.Cached = true
		return res, nil
	}
	if !waClientReady(client) {
		return callResyncResult{}, errCallResyncNotReady
	}
	muts, scans := replayAppStateCallLog(ctx, client, logger)
	cj := newCallJIDs(ctx, client)
	var rows []callLogRow
	var dbg []callLogDebug
	skipped := map[string]int{}
	for _, m := range muts {
		r := m.Action.GetCallLogAction().GetCallLogRecord()
		row, ok := callRecordRow(r, cj, callLogIndexPeer(m.Index), callSourceAppState)
		if ok {
			rows = append(rows, row)
		} else {
			skipped[callSkipReason(r)]++
		}
		if debug {
			dbg = append(dbg, newCallLogDebug(m, ok))
		}
	}
	st, err := ms.upsertCallRows(rows)
	if err != nil {
		return callResyncResult{}, err
	}
	res := callResyncResult{Success: true, Collections: scans, Records: len(rows), Skipped: skipped, callUpsertStats: st}
	if debug {
		res.Debug = dbg
		return res, nil
	}
	cr.last, cr.res = time.Now(), res
	fmt.Printf("← /api/calls/resync call_log=%d records=%d inserted=%d updated=%d\n", len(muts), len(rows), st.Inserted, st.Updated)
	return res, nil
}

// runAsync is used after /api/chats/resync-state so wa-desk's startup call
// also backfills calls without waiting for it.
func (cr *callResyncer) runAsync(client *whatsmeow.Client, ms *MessageStore) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), chatStateResyncTimeout)
		defer cancel()
		if _, err := cr.run(ctx, client, ms, nil, false); err != nil {
			fmt.Printf("Call log resync failed: %v\n", err)
		}
	}()
}

// callLogResyncer is shared by /api/calls/resync and /api/chats/resync-state.
var callLogResyncer = &callResyncer{}

func registerCallLogEndpoints(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, ms *MessageStore) {
	mux.HandleFunc("/api/calls/resync", auth(func(w http.ResponseWriter, r *http.Request) {
		callLogResyncer.serve(w, r, client, ms)
	}))
}

func (cr *callResyncer) serve(w http.ResponseWriter, r *http.Request, client *whatsmeow.Client, ms *MessageStore) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), chatStateResyncTimeout)
	defer cancel()
	// ?debug=1 bypasses the cache and lists every call_log mutation.
	res, err := cr.run(ctx, client, ms, nil, r.URL.Query().Get("debug") == "1")
	if errors.Is(err, errCallResyncNotReady) {
		writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
		return
	} else if err != nil {
		writeLocalError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeLocalJSON(w, http.StatusOK, res)
}
