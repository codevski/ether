package floppy

import (
	"context"
	"database/sql"
	"time"

	"github.com/braedonsaunders/ether/internal/state"
)

// Enqueue records a local completion for a linked viewer. Imported history
// never echoes back out, account-sourced events are skipped, and an unwatch
// never deletes anything in Floppy.
func Enqueue(ctx context.Context, db *sql.DB, ev state.Event) error {
	if ev.Imported || ev.Account || (ev.Kind != state.EventCompleted && ev.Kind != state.EventScrobble) || ev.UserID <= 0 || ev.At.IsZero() {
		return nil
	}
	if _, err := StopPayload(ev.Key, ev.At); err != nil {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockViewer(ctx, db, tx, ev.UserID); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO floppy_outbox(user_id,rating_key,watched_at) SELECT ?,?,? WHERE EXISTS (SELECT 1 FROM floppy_accounts WHERE user_id=?) AND (SELECT COUNT(*) FROM floppy_outbox WHERE user_id=?)<? ON CONFLICT DO NOTHING`,
		ev.UserID, int64(ev.Key), ev.At.UTC().Truncate(time.Second).Unix(), ev.UserID, ev.UserID, maxQueued)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if _, err = tx.ExecContext(ctx, `UPDATE floppy_accounts SET last_warning=? WHERE user_id=? AND (SELECT COUNT(*) FROM floppy_outbox WHERE user_id=?)>=?`, warnQueueFull, ev.UserID, ev.UserID, maxQueued); err != nil {
			return err
		}
	}
	return tx.Commit()
}
