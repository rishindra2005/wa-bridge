package main

import (
	"context"
	"net/http"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// fetchLatestWAVersion is swapped out in tests.
var fetchLatestWAVersion = func(ctx context.Context) (*store.WAVersionContainer, error) {
	return whatsmeow.GetLatestVersion(ctx, &http.Client{Timeout: 15 * time.Second})
}

// refreshWAVersion asks web.whatsapp.com which client revision it serves and
// switches to it when it is newer than the one in use. It never moves
// backwards, so a bad or stale answer cannot undo a library upgrade.
func refreshWAVersion(ctx context.Context, logger waLog.Logger) error {
	latest, err := fetchLatestWAVersion(ctx)
	if err != nil {
		logger.Warnf("Could not fetch the current WhatsApp Web version, keeping %s: %v", store.GetWAVersion(), err)
		return err
	}
	current := store.GetWAVersion()
	if newerWAVersion(*latest, current) {
		store.SetWAVersion(*latest)
		logger.Infof("WhatsApp Web version updated %s -> %s", current, *latest)
	}
	return nil
}

func newerWAVersion(a, b store.WAVersionContainer) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}
