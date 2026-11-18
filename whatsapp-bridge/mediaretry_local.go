package main

// Media retry: when the WhatsApp CDN no longer holds an older file (403/404/410),
// ask the primary phone to re-upload it (whatsmeow SendMediaRetryReceipt), wait
// for the events.MediaRetry answer, then download from the new direct path.
// Works only while the phone still has the file locally.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

var (
	mediaRetryMu      sync.Mutex
	mediaRetryWaiters = map[string]chan *events.MediaRetry{}
)

const mediaRetryTimeout = 90 * time.Second

func isExpiredMediaError(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
	// Hash mismatches are not retried: a phone re-upload never fixed them in practice.
}

// deliverMediaRetry is called from the client event handler.
func deliverMediaRetry(evt *events.MediaRetry) {
	mediaRetryMu.Lock()
	ch, ok := mediaRetryWaiters[evt.MessageID]
	mediaRetryMu.Unlock()
	if ok {
		select {
		case ch <- evt:
		default:
		}
	}
}

func retryExpiredMediaDownload(client *whatsmeow.Client, d *MediaDownloader, messageID, chatJID, sender string, isFromMe bool) ([]byte, error) {
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		return nil, fmt.Errorf("media retry: bad chat jid: %w", err)
	}
	info := &types.MessageInfo{
		ID: messageID,
		MessageSource: types.MessageSource{
			Chat:     chat,
			IsFromMe: isFromMe,
			IsGroup:  chat.Server == types.GroupServer,
		},
	}
	if info.IsGroup {
		switch {
		case isFromMe && client.Store.ID != nil:
			info.Sender = client.Store.ID.ToNonAD()
		case strings.Contains(sender, "@"):
			info.Sender, _ = types.ParseJID(sender)
		case sender != "":
			info.Sender = types.NewJID(sender, types.DefaultUserServer)
		default:
			return nil, fmt.Errorf("media retry: unknown group sender")
		}
	}

	ch := make(chan *events.MediaRetry, 1)
	mediaRetryMu.Lock()
	mediaRetryWaiters[messageID] = ch
	mediaRetryMu.Unlock()
	defer func() {
		mediaRetryMu.Lock()
		delete(mediaRetryWaiters, messageID)
		mediaRetryMu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), mediaRetryTimeout)
	defer cancel()
	if err := client.SendMediaRetryReceipt(ctx, info, d.MediaKey); err != nil {
		return nil, fmt.Errorf("media retry: send receipt: %w", err)
	}

	var evt *events.MediaRetry
	select {
	case evt = <-ch:
	case <-ctx.Done():
		return nil, fmt.Errorf("media retry: phone did not answer within %s (is it online?)", mediaRetryTimeout)
	}
	if evt.Error != nil {
		return nil, fmt.Errorf("media retry: phone returned error code %d", evt.Error.Code)
	}
	notif, err := whatsmeow.DecryptMediaRetryNotification(evt, d.MediaKey)
	if err != nil {
		return nil, fmt.Errorf("media retry: decrypt: %w", err)
	}
	if notif.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
		return nil, fmt.Errorf("media retry: phone result %s (file no longer on phone?)", notif.GetResult())
	}
	data, err := client.DownloadMediaWithPath(ctx, notif.GetDirectPath(), d.FileEncSHA256, d.FileSHA256, d.MediaKey, d.MediaType, "", false)
	if err != nil {
		return nil, fmt.Errorf("media retry: re-uploaded copy failed: %w", err)
	}
	return data, nil
}
