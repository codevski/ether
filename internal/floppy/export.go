package floppy

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/retryafter"
)

// Warning codes stored in floppy_accounts.last_warning and shown in the
// console.
const (
	warnAuthRejected  = "auth_rejected"  // Floppy refused the token; the viewer must paste a new one
	warnQueueFull     = "queue_full"     // the outbox hit maxQueued and dropped new plays
	warnNotFound      = "not_found"      // Floppy could not resolve a title; that play was dropped
	warnUnreachable   = "unreachable"    // network or server error; retrying
	warnBadAddress    = "bad_address"    // something other than Floppy answered at the address
	warnNotConfigured = "not_configured" // the owner has not set the server address
)

// transientWarnings clear themselves on the next successful delivery.
var transientWarnings = []any{warnUnreachable, warnBadAddress, warnNotConfigured}

// batchSize bounds how many plays one viewer sends per lease.
const batchSize = 25

// Service delivers queued plays for one Floppy server.
type Service struct {
	Client Client
	Tokens TokenStore
	Now    func() time.Time
}

func (s Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Flush delivers up to batchSize queued plays, oldest first, under the
// viewer's lease. The caller runs it only on the cluster leader. Each stop
// carries an Idempotency-Key, so a re-send after an uncertain response is
// not counted as a second play.
func (s Service) Flush(ctx context.Context, user int64) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	lease, err := s.Tokens.AcquireLease(ctx, user, s.now())
	if err != nil {
		return err
	}
	defer func() {
		c, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		_ = s.Tokens.ReleaseLease(c, user, lease)
	}()
	token, err := s.Tokens.Load(ctx, user)
	if err != nil {
		return err
	}
	for i := 0; i < batchSize; i++ {
		var key, at int64
		err = s.Tokens.DB.QueryRowContext(ctx, `SELECT o.rating_key,o.watched_at FROM floppy_outbox o JOIN floppy_accounts a ON a.user_id=o.user_id WHERE o.user_id=? AND a.lease_id=? AND a.lease_until>? ORDER BY o.watched_at,o.rating_key LIMIT 1`, user, lease, s.now().UnixMilli()).Scan(&key, &at)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		err = s.Client.PushPlay(ctx, token, user, core.RatingKey(key), time.Unix(at, 0))
		if errors.Is(err, ErrUnsupported) {
			if err = s.drop(ctx, user, lease, key, at); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return s.failure(ctx, user, lease, err)
		}
		if err = s.sent(ctx, user, lease, key, at); err != nil {
			return err
		}
	}
	return nil
}

func (s Service) sent(ctx context.Context, user int64, lease string, key, at int64) error {
	tx, err := s.Tokens.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE floppy_accounts SET last_sent=?,last_warning=CASE WHEN last_warning IN (?,?,?) THEN '' ELSE last_warning END WHERE user_id=? AND lease_id=? AND lease_until>?`,
		append(append([]any{s.now().UnixMilli()}, transientWarnings...), user, lease, s.now().UnixMilli())...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return ErrBusy
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM floppy_outbox WHERE user_id=? AND rating_key=? AND watched_at=?`, user, key, at); err != nil {
		return err
	}
	return tx.Commit()
}

func (s Service) drop(ctx context.Context, user int64, lease string, key, at int64) error {
	tx, err := s.Tokens.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE floppy_accounts SET last_warning=? WHERE user_id=? AND lease_id=? AND lease_until>?`, warnNotFound, user, lease, s.now().UnixMilli())
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return ErrBusy
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM floppy_outbox WHERE user_id=? AND rating_key=? AND watched_at=?`, user, key, at); err != nil {
		return err
	}
	return tx.Commit()
}

// failure parks the viewer's delivery after an error that a retry might
// fix, and records why. A rejected token is parked for a year: only a new
// token (which clears the backoff) can help.
func (s Service) failure(ctx context.Context, user int64, lease string, err error) error {
	now := s.now()
	delay, warning := time.Minute, warnUnreachable
	var h *HTTPError
	switch {
	case errors.Is(err, ErrNotConfigured):
		delay, warning = 5*time.Minute, warnNotConfigured
	case errors.As(err, &h) && (h.Status == http.StatusUnauthorized || h.Status == http.StatusForbidden):
		delay, warning = 365*24*time.Hour, warnAuthRejected
	case errors.As(err, &h) && h.Status == http.StatusTooManyRequests:
		if d, ok := retryafter.Parse(h.RetryAfter, now, 0); ok && d >= time.Second {
			delay = d
		}
	case errors.As(err, &h) && !h.FromFloppy && h.Status >= 400 && h.Status < 500:
		delay, warning = 5*time.Minute, warnBadAddress
	}
	if _, e := s.Tokens.DB.ExecContext(ctx, `UPDATE floppy_accounts SET backoff_until=?,last_warning=? WHERE user_id=? AND lease_id=?`, now.Add(delay).UnixMilli(), warning, user, lease); e != nil {
		return e
	}
	return err
}

// RunDelivery is a leader-only loop. Every node enqueues state events; a
// shared per-viewer lease fences concurrent delivery and disconnects.
func RunDelivery(ctx context.Context, service func() Service, enabled func() bool, log *slog.Logger) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	runDelivery(ctx, service, enabled, log, ticker.C)
}

func runDelivery(ctx context.Context, service func() Service, enabled func() bool, log *slog.Logger, ticks <-chan time.Time) {
	if log == nil {
		log = slog.Default()
	}
	var cursor int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
		if !enabled() {
			continue
		}
		s := service()
		rows, err := s.Tokens.DB.QueryContext(ctx, `SELECT user_id FROM (SELECT DISTINCT o.user_id FROM floppy_outbox o JOIN floppy_accounts a ON a.user_id=o.user_id WHERE a.backoff_until<=?) queued ORDER BY CASE WHEN user_id > ? THEN 0 ELSE 1 END, user_id LIMIT 100`, s.now().UnixMilli(), cursor)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn("floppy: queue scan failed", "err", err)
			}
			continue
		}
		var users []int64
		for rows.Next() {
			var id int64
			if rows.Scan(&id) == nil {
				users = append(users, id)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			continue
		}
		// Rotate the starting viewer so one stuck account cannot starve
		// the rest.
		if len(users) > 0 {
			cursor = users[0]
		}
		for _, id := range users {
			if ctx.Err() != nil {
				return
			}
			if err := s.Flush(ctx, id); err != nil && !errors.Is(err, ErrBusy) && ctx.Err() == nil {
				log.Warn("floppy: delivery failed", "viewer", id, "err", err)
			}
		}
	}
}
