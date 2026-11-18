package main

// Call additions for wa-desk:
//
//   - POST /api/call/reject {call_id, caller_jid} rejects an incoming call that
//     is still ringing (calls.result = 'in_progress'), then marks the row
//     result='rejected', ended_at=now. A later CallTerminate keeps 'rejected'
//     (see MarkCallTerminated).
//   - offerCallType inspects a 1:1 CallOffer node for a video child so the
//     calls row gets call_type='video' instead of the 'voice' default.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

var waRejectCall = func(ctx context.Context, c *whatsmeow.Client, callFrom types.JID, callID string) error {
	return c.RejectCall(ctx, callFrom, callID)
}

// offerCallType returns "video" when the offer node (or any descendant) is a
// <video> element or carries a media/type/call-type attribute of "video";
// otherwise "voice".
func offerCallType(node *waBinary.Node) string {
	if nodeHasVideo(node, 0) {
		return "video"
	}
	return "voice"
}

func nodeHasVideo(n *waBinary.Node, depth int) bool {
	if n == nil || depth > 16 {
		return false
	}
	if n.Tag == "video" {
		return true
	}
	for _, key := range []string{"media", "type", "call-type", "call_type"} {
		if v, ok := n.Attrs[key]; ok {
			if s, ok := v.(string); ok && strings.EqualFold(s, "video") {
				return true
			}
		}
	}
	children, ok := n.Content.([]waBinary.Node)
	if !ok {
		return false
	}
	for i := range children {
		if nodeHasVideo(&children[i], depth+1) {
			return true
		}
	}
	return false
}

type rejectCallRequest struct {
	CallID    string `json:"call_id"`
	CallerJID string `json:"caller_jid"`
}

// findRingingCall returns the chat_jid of the in-progress calls row for
// callID whose caller (from_jid) or 1:1 chat matches caller.
func (store *MessageStore) findRingingCall(callID, caller string) (string, error) {
	var chatJID string
	err := store.db.QueryRow(
		`SELECT chat_jid FROM calls
		 WHERE call_id = ? AND result = 'in_progress' AND (from_jid = ? OR chat_jid = ?)
		 LIMIT 1`,
		callID, caller, caller,
	).Scan(&chatJID)
	return chatJID, err
}

// markCallRejectedByUs finalizes a call we rejected from the REST API.
func (store *MessageStore) markCallRejectedByUs(callID, chatJID string, at time.Time) error {
	_, err := store.db.Exec(
		`UPDATE calls SET result = 'rejected', ended_at = ?, duration_sec = 0
		 WHERE call_id = ? AND chat_jid = ? AND result = 'in_progress'`,
		at, callID, chatJID,
	)
	return err
}

func registerCallEndpoints(mux *http.ServeMux, auth func(http.HandlerFunc) http.HandlerFunc, client *whatsmeow.Client, store *MessageStore) {
	mux.HandleFunc("/api/call/reject", auth(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req rejectCallRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
			writeLocalError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		callID := strings.TrimSpace(req.CallID)
		rawCaller := strings.TrimSpace(req.CallerJID)
		if callID == "" || rawCaller == "" {
			writeLocalError(w, http.StatusBadRequest, "call_id and caller_jid are required")
			return
		}
		caller, err := types.ParseJID(rawCaller)
		if err != nil || caller.User == "" || !isUserServer(caller.Server) {
			writeLocalError(w, http.StatusBadRequest, "invalid caller_jid")
			return
		}
		caller = caller.ToNonAD()

		chatJID, err := store.findRingingCall(callID, caller.String())
		if errors.Is(err, sql.ErrNoRows) {
			writeLocalError(w, http.StatusConflict, "call is not in progress")
			return
		} else if err != nil {
			writeLocalError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !waClientReady(client) {
			writeLocalError(w, http.StatusServiceUnavailable, notConnectedMessage)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), liveCallTimeout)
		defer cancel()
		if err := waRejectCall(ctx, client, caller, callID); err != nil {
			writeLocalError(w, http.StatusBadGateway, "reject failed: "+err.Error())
			return
		}
		if err := store.markCallRejectedByUs(callID, chatJID, time.Now()); err != nil {
			// The reject went out; report success but note the store failure.
			writeLocalJSON(w, http.StatusOK, SendMessageResponse{Success: true, Message: "call rejected (failed to update calls row: " + err.Error() + ")"})
			return
		}
		writeLocalJSON(w, http.StatusOK, SendMessageResponse{Success: true, Message: "call rejected"})
	}))
}
