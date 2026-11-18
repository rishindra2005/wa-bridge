package main

// Delivery/read receipts for our own outgoing messages (wa-desk ticks).
//
// events.Receipt carries receipts from other users about messages WE sent:
// type "" (delivered), "read" and "played". They are stored per message in
// message_receipts, and the status only ever moves forward
// (delivered < read < played), because receipts can arrive out of order and a
// group delivers one receipt per participant. In groups a message counts as
// read once any participant has read it.
//
// Self receipts (read-self, or a group read with IsFromMe) are handled by the
// existing chats.last_read_time path in main.go and are ignored here, as are
// retry/sender/server-error/inactive/peer_msg/hist_sync receipts.

import (
	"database/sql"
	"fmt"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	receiptStatusDelivered = "delivered"
	receiptStatusRead      = "read"
	receiptStatusPlayed    = "played"
)

// receiptRankSQL maps a status column to its rank; used on both sides of the
// upsert's WHERE so a lower status never overwrites a higher one.
const receiptRankSQL = `(CASE %s WHEN 'played' THEN 3 WHEN 'read' THEN 2 WHEN 'delivered' THEN 1 ELSE 0 END)`

var upsertReceiptSQL = fmt.Sprintf(`
	INSERT INTO message_receipts (message_id, chat_jid, status, updated_at)
	VALUES (?, ?, ?, ?)
	ON CONFLICT(message_id, chat_jid) DO UPDATE
	   SET status = excluded.status, updated_at = excluded.updated_at
	 WHERE %s > %s`,
	fmt.Sprintf(receiptRankSQL, "excluded.status"),
	fmt.Sprintf(receiptRankSQL, "message_receipts.status"))

func ensureReceiptsSchema(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS message_receipts (
			message_id TEXT,
			chat_jid TEXT,
			status TEXT,
			updated_at TIMESTAMP,
			PRIMARY KEY (message_id, chat_jid)
		);
		CREATE INDEX IF NOT EXISTS idx_message_receipts_chat ON message_receipts(chat_jid);
	`)
	return err
}

// receiptStatusFor returns the stored status for a receipt from another user
// about our message, or "" when the receipt must be ignored.
func receiptStatusFor(v *events.Receipt) string {
	if v == nil || v.IsFromMe || len(v.MessageIDs) == 0 {
		return ""
	}
	if v.Chat.Server == types.BroadcastServer && v.Chat.User == "status" {
		return "" // status views would only bloat the table
	}
	switch v.Type {
	case types.ReceiptTypeDelivered:
		return receiptStatusDelivered
	case types.ReceiptTypeRead:
		return receiptStatusRead
	case types.ReceiptTypePlayed:
		return receiptStatusPlayed
	default:
		return ""
	}
}

// UpsertReceipts records status for each id, never downgrading. One short
// transaction with a single prepared statement keeps the event loop fast.
func (store *MessageStore) UpsertReceipts(chatJID string, ids []string, status string, at time.Time) error {
	if store == nil || store.db == nil || chatJID == "" || len(ids) == 0 {
		return nil
	}
	if at.IsZero() {
		at = time.Now()
	}
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	stmt, err := tx.Prepare(upsertReceiptSQL)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, err := stmt.Exec(id, chatJID, status, at.UTC()); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			return err
		}
	}
	_ = stmt.Close()
	return tx.Commit()
}

// handleDeliveryReceipt stores ticks for receipts from others. Safe to call
// for every events.Receipt; ignored types return immediately.
func handleDeliveryReceipt(client *whatsmeow.Client, store *MessageStore, v *events.Receipt, logger waLog.Logger) {
	status := receiptStatusFor(v)
	if status == "" {
		return
	}
	chatJID := resolveLIDChat(client, v.Chat, v.SenderAlt, v.RecipientAlt, v.IsFromMe).ToNonAD().String()
	ids := make([]string, len(v.MessageIDs))
	for i, id := range v.MessageIDs {
		ids[i] = string(id)
	}
	if err := store.UpsertReceipts(chatJID, ids, status, v.Timestamp); err != nil && logger != nil {
		logger.Warnf("Failed to store %s receipt for %d message(s) in %s: %v", status, len(ids), chatJID, err)
	}
}
