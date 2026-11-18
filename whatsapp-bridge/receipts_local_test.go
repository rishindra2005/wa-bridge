package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// stubVar replaces *p with v for the duration of the test.
func stubVar[T any](t *testing.T, p *T, v T) {
	t.Helper()
	old := *p
	*p = v
	t.Cleanup(func() { *p = old })
}

func newLocalTestStore(t *testing.T) *MessageStore {
	t.Helper()
	ms := newTestMessageStore(t)
	if err := ensureLocalSchema(ms.db); err != nil {
		t.Fatalf("ensureLocalSchema: %v", err)
	}
	// idempotent
	if err := ensureLocalSchema(ms.db); err != nil {
		t.Fatalf("ensureLocalSchema twice: %v", err)
	}
	return ms
}

func receiptStatus(t *testing.T, ms *MessageStore, id, chat string) string {
	t.Helper()
	var s string
	if err := ms.db.QueryRow(`SELECT status FROM message_receipts WHERE message_id=? AND chat_jid=?`, id, chat).Scan(&s); err != nil {
		return ""
	}
	return s
}

func receiptEvt(chat types.JID, typ types.ReceiptType, fromMe bool, ids ...string) *events.Receipt {
	mids := make([]types.MessageID, len(ids))
	for i, id := range ids {
		mids[i] = types.MessageID(id)
	}
	return &events.Receipt{
		MessageSource: types.MessageSource{Chat: chat, Sender: chat, IsFromMe: fromMe, IsGroup: chat.Server == types.GroupServer},
		MessageIDs:    mids,
		Timestamp:     time.Now(),
		Type:          typ,
	}
}

func TestReceiptsMonotonicUpsert(t *testing.T) {
	ms := newLocalTestStore(t)
	dm := types.NewJID("15550001111", types.DefaultUserServer)
	chat := dm.String()

	steps := []struct {
		typ  types.ReceiptType
		want string
	}{
		{types.ReceiptTypeDelivered, "delivered"},
		{types.ReceiptTypeRead, "read"},
		{types.ReceiptTypeDelivered, "read"}, // late delivery must not downgrade
		{types.ReceiptTypePlayed, "played"},
		{types.ReceiptTypeRead, "played"},
		{types.ReceiptTypeDelivered, "played"},
	}
	for i, st := range steps {
		handleDeliveryReceipt(nil, ms, receiptEvt(dm, st.typ, false, "M1"), nil)
		if got := receiptStatus(t, ms, "M1", chat); got != st.want {
			t.Fatalf("step %d (%q): status = %q, want %q", i, st.typ, got, st.want)
		}
	}
	// read arriving first, then delivered
	handleDeliveryReceipt(nil, ms, receiptEvt(dm, types.ReceiptTypeRead, false, "M2"), nil)
	handleDeliveryReceipt(nil, ms, receiptEvt(dm, types.ReceiptTypeDelivered, false, "M2"), nil)
	if got := receiptStatus(t, ms, "M2", chat); got != "read" {
		t.Fatalf("out-of-order: status = %q, want read", got)
	}
}

func TestReceiptsGroupAndMultipleIDs(t *testing.T) {
	ms := newLocalTestStore(t)
	group := types.NewJID("120363000000000001", types.GroupServer)
	other := types.NewJID("120363000000000002", types.GroupServer)

	evt := receiptEvt(group, types.ReceiptTypeDelivered, false, "A", "B", "C")
	evt.Sender = types.NewJID("15550002222", types.DefaultUserServer)
	handleDeliveryReceipt(nil, ms, evt, nil)
	// one participant reads B and C -> read for the whole group
	evt2 := receiptEvt(group, types.ReceiptTypeRead, false, "B", "C")
	evt2.Sender = types.NewJID("15550003333", types.DefaultUserServer)
	handleDeliveryReceipt(nil, ms, evt2, nil)
	// a second participant's delivery must not downgrade
	handleDeliveryReceipt(nil, ms, receiptEvt(group, types.ReceiptTypeDelivered, false, "B"), nil)
	// same message id in another chat is independent
	handleDeliveryReceipt(nil, ms, receiptEvt(other, types.ReceiptTypeDelivered, false, "B"), nil)

	want := map[string]string{"A": "delivered", "B": "read", "C": "read"}
	for id, w := range want {
		if got := receiptStatus(t, ms, id, group.String()); got != w {
			t.Errorf("%s: status = %q, want %q", id, got, w)
		}
	}
	if got := receiptStatus(t, ms, "B", other.String()); got != "delivered" {
		t.Errorf("other chat B = %q, want delivered", got)
	}
	var n int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM message_receipts`).Scan(&n)
	if n != 4 {
		t.Fatalf("rows = %d, want 4", n)
	}
}

func TestReceiptsIgnoredTypes(t *testing.T) {
	ms := newLocalTestStore(t)
	dm := types.NewJID("15550001111", types.DefaultUserServer)
	group := types.NewJID("120363000000000001", types.GroupServer)
	cases := []*events.Receipt{
		receiptEvt(dm, types.ReceiptTypeReadSelf, true, "X1"),
		receiptEvt(dm, types.ReceiptTypeReadSelf, false, "X2"),
		receiptEvt(group, types.ReceiptTypeRead, true, "X3"), // our own group read
		receiptEvt(dm, types.ReceiptTypeRetry, false, "X4"),
		receiptEvt(dm, types.ReceiptTypeSender, false, "X5"),
		receiptEvt(dm, types.ReceiptTypeServerError, false, "X6"),
		receiptEvt(dm, types.ReceiptTypeInactive, false, "X7"),
		receiptEvt(dm, types.ReceiptTypePeerMsg, false, "X8"),
		receiptEvt(dm, types.ReceiptTypeHistorySync, false, "X9"),
		receiptEvt(dm, types.ReceiptTypePlayedSelf, true, "X10"),
		receiptEvt(types.StatusBroadcastJID, types.ReceiptTypeRead, false, "X11"),
		receiptEvt(dm, types.ReceiptTypeDelivered, false), // no ids
		nil,
	}
	for _, c := range cases {
		handleDeliveryReceipt(nil, ms, c, nil)
	}
	var n int
	_ = ms.db.QueryRow(`SELECT COUNT(*) FROM message_receipts`).Scan(&n)
	if n != 0 {
		t.Fatalf("ignored receipts wrote %d rows", n)
	}
}

func TestReceiptsSelfReadStillMarksChatRead(t *testing.T) {
	// The tick path must not change the existing self-read classification.
	dm := types.NewJID("15550001111", types.DefaultUserServer)
	if !isSelfReadReceipt(receiptEvt(dm, types.ReceiptTypeReadSelf, true, "a")) {
		t.Fatal("read-self no longer classified as self read")
	}
	if receiptStatusFor(receiptEvt(dm, types.ReceiptTypeRead, false, "a")) != "read" {
		t.Fatal("peer read not mapped to read")
	}
}
