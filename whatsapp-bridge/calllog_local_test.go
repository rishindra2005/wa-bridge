package main

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

const (
	tOwn   = "15550000000@s.whatsapp.net"
	tPeer  = "15551112222@s.whatsapp.net"
	tLID   = "77665544@lid"
	tGroup = "120363000000000001@g.us"
)

// testCallJIDs maps tLID to tPeer, like the LID store would.
func testCallJIDs() callJIDs {
	own, _ := types.ParseJID(tOwn)
	return callJIDs{own: own, norm: func(j types.JID) types.JID {
		if j.String() == tLID {
			p, _ := types.ParseJID(tPeer)
			return p
		}
		return j
	}}
}

func rec(id string, res waSyncAction.CallLogRecord_CallResult, incoming, video bool, start, dur int64) *waSyncAction.CallLogRecord {
	return &waSyncAction.CallLogRecord{
		CallID: proto.String(id), CallResult: res.Enum(), IsIncoming: proto.Bool(incoming),
		IsVideo: proto.Bool(video), StartTime: proto.Int64(start), Duration: proto.Int64(dur),
	}
}

func TestCallRecordRowMapping(t *testing.T) {
	cj := testCallJIDs()
	start := int64(1_760_000_000)

	// Incoming answered 1:1 video call from a LID creator → phone form.
	r := rec("A", waSyncAction.CallLogRecord_CONNECTED, true, true, start*1000, 95)
	r.CallCreatorJID = proto.String(tLID)
	row, ok := callRecordRow(r, cj, "", callSourceAppState)
	if !ok {
		t.Fatal("expected row")
	}
	if row.ChatJID != tPeer || row.FromJID != tPeer || row.IsFromMe || row.CallType != "video" || row.IsGroup {
		t.Fatalf("bad identity: %+v", row)
	}
	if row.Result != "ended" || row.Duration.Int64 != 95 || !row.Timestamp.Equal(time.Unix(start, 0)) ||
		!row.EndedAt.Time.Equal(time.Unix(start+95, 0)) || row.Reason.String != "app_state:connected" {
		t.Fatalf("bad outcome: %+v", row)
	}

	// Outgoing cancelled call placed from the phone: chat is the participant.
	r = rec("B", waSyncAction.CallLogRecord_CANCELLED, false, false, start, 7)
	r.CallCreatorJID = proto.String(tOwn)
	r.Participants = []*waSyncAction.CallLogRecord_ParticipantInfo{{UserJID: proto.String(tOwn)}, {UserJID: proto.String(tLID)}}
	row, ok = callRecordRow(r, cj, "", callSourceHistory)
	if !ok || row.ChatJID != tPeer || row.FromJID != tOwn || !row.IsFromMe || row.Result != "missed" ||
		row.Duration.Int64 != 0 || row.Reason.String != "history_sync:cancelled" || row.CallType != "voice" {
		t.Fatalf("outgoing: ok=%v %+v", ok, row)
	}

	// Outgoing with no participants falls back to the index peer.
	r = rec("C", waSyncAction.CallLogRecord_REJECTED, false, false, start, 0)
	row, ok = callRecordRow(r, cj, tPeer, callSourceAppState)
	if !ok || row.ChatJID != tPeer || row.Result != "rejected" {
		t.Fatalf("index peer: ok=%v %+v", ok, row)
	}

	// Group call.
	r = rec("D", waSyncAction.CallLogRecord_MISSED, true, false, start, 0)
	r.GroupJID = proto.String(tGroup)
	r.CallCreatorJID = proto.String(tLID)
	row, ok = callRecordRow(r, cj, "", callSourceAppState)
	if !ok || row.ChatJID != tGroup || !row.IsGroup || row.FromJID != tPeer || row.Result != "missed" {
		t.Fatalf("group: ok=%v %+v", ok, row)
	}

	// As WhatsApp sends them: creator is us even when incoming, participants
	// are the other parties only.
	part := func(j string, res waSyncAction.CallLogRecord_CallResult) *waSyncAction.CallLogRecord_ParticipantInfo {
		return &waSyncAction.CallLogRecord_ParticipantInfo{UserJID: proto.String(j), CallResult: res.Enum()}
	}
	r = rec("I", waSyncAction.CallLogRecord_CONNECTED, true, false, start, 12)
	r.CallCreatorJID = proto.String(tOwn)
	r.Participants = []*waSyncAction.CallLogRecord_ParticipantInfo{part(tLID, waSyncAction.CallLogRecord_CONNECTED)}
	row, ok = callRecordRow(r, cj, tOwn, callSourceAppState)
	if !ok || row.ChatJID != tPeer || row.FromJID != tPeer || row.IsFromMe || row.IsGroup {
		t.Fatalf("incoming with own creator: ok=%v %+v", ok, row)
	}
	r.Participants = nil
	if _, ok := callRecordRow(r, cj, tOwn, callSourceAppState); ok {
		t.Fatal("incoming record without a peer must be skipped")
	}

	// Multi-party call: INVALID overall, participants connected → ended, group.
	other := "15553334444@s.whatsapp.net"
	r = rec("J", waSyncAction.CallLogRecord_INVALID, false, false, start, 600)
	r.CallCreatorJID = proto.String(tOwn)
	r.Participants = []*waSyncAction.CallLogRecord_ParticipantInfo{
		part(tLID, waSyncAction.CallLogRecord_CONNECTED), part(other, waSyncAction.CallLogRecord_MISSED)}
	row, ok = callRecordRow(r, cj, "", callSourceAppState)
	if !ok || row.Result != "ended" || row.Duration.Int64 != 600 || !row.IsGroup || row.ChatJID != tPeer ||
		row.FromJID != tOwn || row.Reason.String != "app_state:invalid" {
		t.Fatalf("multi-party: ok=%v %+v", ok, row)
	}

	// Not finished / unusable records are skipped.
	for name, r := range map[string]*waSyncAction.CallLogRecord{
		"ongoing":  rec("E", waSyncAction.CallLogRecord_ONGOING, true, false, start, 0),
		"upcoming": rec("F", waSyncAction.CallLogRecord_UPCOMING, true, false, start, 0),
		"no id":    rec("", waSyncAction.CallLogRecord_MISSED, true, false, start, 0),
		"no time":  rec("G", waSyncAction.CallLogRecord_MISSED, true, false, 0, 0),
		"no chat":  rec("H", waSyncAction.CallLogRecord_MISSED, false, false, start, 0),
	} {
		if _, ok := callRecordRow(r, cj, "", callSourceAppState); ok {
			t.Errorf("%s: expected skip", name)
		}
	}
	if _, ok := callRecordRow(nil, cj, "", callSourceAppState); ok {
		t.Error("nil record: expected skip")
	}
}

func TestCallMessageAndStubRows(t *testing.T) {
	cj := testCallJIDs()
	peer, _ := types.ParseJID(tPeer)
	ts := time.Unix(1_760_000_000, 0)
	cl := &waE2E.CallLogMessage{IsVideo: proto.Bool(true), CallOutcome: waE2E.CallLogMessage_CONNECTED.Enum(), DurationSecs: proto.Int64(30)}
	row, ok := callMessageRow(cl, "M1", peer, types.EmptyJID, true, ts, cj)
	if !ok || row.CallID != "msg:M1" || row.ChatJID != tPeer || row.FromJID != tOwn || !row.IsFromMe ||
		row.Result != "ended" || row.Duration.Int64 != 30 || row.CallType != "video" || row.Reason.String != "message:connected" {
		t.Fatalf("message row: ok=%v %+v", ok, row)
	}
	if _, ok := callMessageRow(&waE2E.CallLogMessage{CallOutcome: waE2E.CallLogMessage_ONGOING.Enum()}, "M2", peer, peer, false, ts, cj); ok {
		t.Error("ongoing message should be skipped")
	}
	row, ok = stubCallRow(waWeb.WebMessageInfo_CALL_MISSED_VIDEO, "S1", peer, types.EmptyJID, ts)
	if !ok || row.CallID != "msg:S1" || row.FromJID != tPeer || row.Result != "missed" || row.CallType != "video" || row.IsFromMe {
		t.Fatalf("stub row: ok=%v %+v", ok, row)
	}
	if _, ok := stubCallRow(waWeb.WebMessageInfo_REVOKE, "S2", peer, peer, ts); ok {
		t.Error("non-call stub should be skipped")
	}
}

func TestMergeCallRow(t *testing.T) {
	ts := time.Unix(1_760_000_000, 0)
	in := callLogRow{CallID: "X", ChatJID: tPeer, FromJID: tPeer, Timestamp: ts, CallType: "voice", Result: "ended",
		Duration: sql.NullInt64{Int64: 60, Valid: true}, EndedAt: sql.NullTime{Time: ts.Add(time.Minute), Valid: true},
		Reason: sql.NullString{String: "app_state:connected", Valid: true}}

	ringing := callLogRow{CallID: "X", ChatJID: tLID, FromJID: tLID, Timestamp: ts, CallType: "video", Result: "in_progress"}
	out, changed := mergeCallRow(ringing, in)
	if !changed || out.Result != "ended" || out.Duration.Int64 != 60 || out.ChatJID != tPeer || out.FromJID != tPeer || out.CallType != "video" {
		t.Fatalf("in_progress merge: %+v", out)
	}

	live := callLogRow{CallID: "X", ChatJID: tPeer, FromJID: tPeer, Timestamp: ts, CallType: "voice", Result: "rejected",
		Duration: sql.NullInt64{Int64: 0, Valid: true}, EndedAt: sql.NullTime{Time: ts, Valid: true},
		Reason: sql.NullString{String: "", Valid: true}}
	out, changed = mergeCallRow(live, in)
	if !changed || out.Result != "rejected" || out.Duration.Int64 != 0 || !out.EndedAt.Time.Equal(ts) || out.Reason.String != "app_state:connected" {
		t.Fatalf("final row must keep live data: %+v", out)
	}
	if _, changed = mergeCallRow(out, in); changed {
		t.Fatal("second merge must be a no-op")
	}
}

func callCount(t *testing.T, ms *MessageStore) int {
	t.Helper()
	var n int
	if err := ms.db.QueryRow(`SELECT COUNT(*) FROM calls`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestUpsertCallRows(t *testing.T) {
	ms := newLocalTestStore(t)
	cj := testCallJIDs()
	start := time.Now().Add(-time.Hour).Truncate(time.Second)

	// A live call still ringing, keyed by LID, and a finished live call.
	if err := ms.StoreCallOffer("LIVE1", tLID, tLID, start, false, "voice", false); err != nil {
		t.Fatal(err)
	}
	if err := ms.StoreCallOffer("LIVE2", tPeer, tPeer, start.Add(-time.Hour), false, "voice", false); err != nil {
		t.Fatal(err)
	}
	if err := ms.MarkCallTerminated("LIVE2", tPeer, "timeout", start.Add(-time.Hour+20*time.Second)); err != nil {
		t.Fatal(err)
	}

	mk := func(id string, res waSyncAction.CallLogRecord_CallResult, at time.Time, dur int64) callLogRow {
		r := rec(id, res, true, false, at.Unix(), dur)
		r.CallCreatorJID = proto.String(tLID)
		row, ok := callRecordRow(r, cj, "", callSourceAppState)
		if !ok {
			t.Fatalf("record %s skipped", id)
		}
		return row
	}
	rows := []callLogRow{
		mk("LIVE1", waSyncAction.CallLogRecord_CONNECTED, start, 42),                 // finalizes the ringing row
		mk("LIVE2", waSyncAction.CallLogRecord_CONNECTED, start.Add(-time.Hour), 99), // must not override 'missed'
		mk("OLD1", waSyncAction.CallLogRecord_MISSED, start.Add(-48*time.Hour), 0),   // new
		mk("OLD1", waSyncAction.CallLogRecord_MISSED, start.Add(-48*time.Hour), 0),   // duplicate in same batch
	}
	st, err := ms.upsertCallRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	if st.Inserted != 1 || st.Updated != 1 || st.Unchanged != 2 || callCount(t, ms) != 3 {
		t.Fatalf("stats %+v count %d", st, callCount(t, ms))
	}
	if res, _ := callRow(t, ms, "LIVE1", tPeer); res != "ended" {
		t.Fatalf("LIVE1 result %q (row should be re-keyed to phone JID)", res)
	}
	var dur int64
	_ = ms.db.QueryRow(`SELECT duration_sec FROM calls WHERE call_id='LIVE1'`).Scan(&dur)
	if dur != 42 {
		t.Fatalf("LIVE1 duration %d", dur)
	}
	var res, reason string
	_ = ms.db.QueryRow(`SELECT result, reason FROM calls WHERE call_id='LIVE2'`).Scan(&res, &reason)
	if res != "missed" || reason != "timeout" {
		t.Fatalf("LIVE2 overwritten: %s %s", res, reason)
	}

	// Replaying the same data changes nothing.
	st, err = ms.upsertCallRows(rows)
	if err != nil || st.Inserted != 0 || st.Updated != 0 || callCount(t, ms) != 3 {
		t.Fatalf("replay: %+v %v", st, err)
	}

	// A synthetic message row next to a real call is dropped...
	peer, _ := types.ParseJID(tPeer)
	cl := &waE2E.CallLogMessage{CallOutcome: waE2E.CallLogMessage_MISSED.Enum()}
	syn, _ := callMessageRow(cl, "M1", peer, peer, false, start.Add(-48*time.Hour+30*time.Second), cj)
	if st, err = ms.upsertCallRows([]callLogRow{syn}); err != nil || st.Inserted != 0 || callCount(t, ms) != 3 {
		t.Fatalf("synthetic near real: %+v %v", st, err)
	}
	// ...a lone one is kept, and later replaced by the real record.
	lone, _ := callMessageRow(cl, "M2", peer, peer, false, start.Add(-100*time.Hour), cj)
	if st, err = ms.upsertCallRows([]callLogRow{lone}); err != nil || st.Inserted != 1 || callCount(t, ms) != 4 {
		t.Fatalf("lone synthetic: %+v %v", st, err)
	}
	real := mk("REAL", waSyncAction.CallLogRecord_MISSED, start.Add(-100*time.Hour+10*time.Second), 0)
	if st, err = ms.upsertCallRows([]callLogRow{real}); err != nil || st.Inserted != 1 || st.Replaced != 1 || callCount(t, ms) != 4 {
		t.Fatalf("real replaces synthetic: %+v %v", st, err)
	}
	var n int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM calls WHERE call_id LIKE 'msg:%'`).Scan(&n)
	if n != 0 {
		t.Fatalf("synthetic rows left: %d", n)
	}
}

func TestUpsertCallRowsBatches(t *testing.T) {
	ms := newLocalTestStore(t)
	cj := testCallJIDs()
	var rows []callLogRow
	base := time.Now().Add(-1000 * time.Hour)
	for i := 0; i < callBatchSize*2+5; i++ {
		r := rec("B"+time.Duration(i).String(), waSyncAction.CallLogRecord_MISSED, true, false, base.Add(time.Duration(i)*time.Hour).Unix(), 0)
		r.CallCreatorJID = proto.String(tPeer)
		row, _ := callRecordRow(r, cj, "", callSourceHistory)
		rows = append(rows, row)
	}
	st, err := ms.upsertCallRows(rows)
	if err != nil || st.Inserted != len(rows) || callCount(t, ms) != len(rows) {
		t.Fatalf("%+v %v", st, err)
	}
}

func TestHistoryCallRows(t *testing.T) {
	stubVar(t, &waPNForLID, func(_ context.Context, _ *whatsmeow.Client, l types.JID) (types.JID, error) {
		if l.String() == tLID {
			return types.ParseJID(tPeer)
		}
		return types.EmptyJID, nil
	})
	r := rec("H1", waSyncAction.CallLogRecord_MISSED, true, false, 1_760_000_000, 0)
	r.CallCreatorJID = proto.String(tLID)
	data := &waHistorySync.HistorySync{
		CallLogRecords: []*waSyncAction.CallLogRecord{r},
		Conversations: []*waHistorySync.Conversation{{
			ID: proto.String(tLID),
			Messages: []*waHistorySync.HistorySyncMsg{
				{Message: &waWeb.WebMessageInfo{
					Key:              &waCommon.MessageKey{ID: proto.String("STUB"), RemoteJID: proto.String(tLID)},
					MessageTimestamp: proto.Uint64(1_760_000_100),
					MessageStubType:  waWeb.WebMessageInfo_CALL_MISSED_VOICE.Enum(),
				}},
				{Message: &waWeb.WebMessageInfo{
					Key:              &waCommon.MessageKey{ID: proto.String("CLM"), RemoteJID: proto.String(tLID), FromMe: proto.Bool(true)},
					MessageTimestamp: proto.Uint64(1_760_000_500),
					Message:          &waE2E.Message{CallLogMesssage: &waE2E.CallLogMessage{CallOutcome: waE2E.CallLogMessage_CONNECTED.Enum(), DurationSecs: proto.Int64(5)}},
				}},
				{Message: &waWeb.WebMessageInfo{
					Key:              &waCommon.MessageKey{ID: proto.String("TXT"), RemoteJID: proto.String(tLID)},
					MessageTimestamp: proto.Uint64(1_760_000_600),
					Message:          &waE2E.Message{Conversation: proto.String("hi")},
				}},
			},
		}},
	}
	recs, msgs := historyCallRows(context.Background(), nil, data)
	if len(recs) != 1 || recs[0].ChatJID != tPeer || recs[0].Reason.String != "history_sync:missed" {
		t.Fatalf("records: %+v", recs)
	}
	if len(msgs) != 2 || msgs[0].CallID != "msg:STUB" || msgs[1].CallID != "msg:CLM" || msgs[1].Result != "ended" || msgs[0].ChatJID != tPeer {
		t.Fatalf("messages: %+v", msgs)
	}

	ms := newLocalTestStore(t)
	storeHistoryCalls(nil, ms, data, waLog.Noop)
	// The stub is 100 s from the real record, so it yields; the CallLogMessage stays.
	if n := callCount(t, ms); n != 2 {
		t.Fatalf("stored %d rows, want 2", n)
	}
}

func TestHandleCallLogAppState(t *testing.T) {
	ms := newLocalTestStore(t)
	r := rec("AS1", waSyncAction.CallLogRecord_REJECTED, true, true, 1_760_000_000, 0)
	r.CallCreatorJID = proto.String(tPeer)
	evt := &events.AppState{Index: []string{"call_log", "AS1"}, SyncActionValue: &waSyncAction.SyncActionValue{
		CallLogAction: &waSyncAction.CallLogAction{CallLogRecord: r},
	}}
	if !handleCallLogAppState(nil, ms, evt, waLog.Noop) {
		t.Fatal("call_log event not handled")
	}
	if res, _ := callRow(t, ms, "AS1", tPeer); res != "rejected" {
		t.Fatalf("result %q", res)
	}
	if handleCallLogAppState(nil, ms, &events.AppState{Index: []string{"archive", tPeer}}, waLog.Noop) {
		t.Fatal("other index must not be handled")
	}
}
