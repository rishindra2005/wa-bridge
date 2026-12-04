package main

import (
	"time"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// staleCallAge: an incoming call still 'in_progress' after this long was missed
// (its end event never reached this linked device).
const staleCallAge = 2 * time.Minute

// staleCallSweepInterval is how often the background sweep runs.
const staleCallSweepInterval = time.Minute

// CloseStaleCalls marks calls still ringing (result 'in_progress') whose offer is older than
// now-staleCallAge as missed, with reason 'stale' and ended_at = their offer time.
// Returns how many rows changed.
//
// StoreCallOffer hands a time.Time to go-sqlite3, which stores it as text in the
// time's own zone (e.g. "2026-01-02 15:04:05+05:30"). Plain string comparison would
// be wrong across zone offsets, so both sides go through julianday(), which parses
// the offset and yields an absolute instant.
func (store *MessageStore) CloseStaleCalls(now time.Time) (int64, error) {
	res, err := store.db.Exec(
		`UPDATE calls SET result = 'missed', reason = 'stale', ended_at = timestamp
		 WHERE result = 'in_progress' AND julianday(timestamp) < julianday(?)`,
		now.Add(-staleCallAge),
	)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// sweepStaleCalls runs CloseStaleCalls once and logs when rows were closed.
func sweepStaleCalls(store *MessageStore, logger waLog.Logger) {
	n, err := store.CloseStaleCalls(time.Now())
	if err != nil {
		logger.Warnf("Failed to close stale calls: %v", err)
		return
	}
	if n > 0 {
		logger.Infof("Closed %d stale in-progress call(s) as missed", n)
	}
}

// startStaleCallSweeper runs sweepStaleCalls every staleCallSweepInterval until
// stop is closed.
func startStaleCallSweeper(store *MessageStore, logger waLog.Logger, stop <-chan struct{}) {
	go func() {
		ticker := time.NewTicker(staleCallSweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sweepStaleCalls(store, logger)
			case <-stop:
				return
			}
		}
	}()
}
