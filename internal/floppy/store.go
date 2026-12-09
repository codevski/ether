package floppy

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/store"
)

func init() {
	store.Register("floppy", 1, `CREATE TABLE floppy_accounts (
 user_id INTEGER PRIMARY KEY,
 api_token TEXT NOT NULL,
 lease_id TEXT NOT NULL DEFAULT '',
 lease_until INTEGER NOT NULL DEFAULT 0,
 backoff_until INTEGER NOT NULL DEFAULT 0,
 last_sent INTEGER NOT NULL DEFAULT 0,
 last_warning TEXT NOT NULL DEFAULT ''
 );
 CREATE TABLE floppy_outbox (
 user_id INTEGER NOT NULL,
 rating_key INTEGER NOT NULL,
 watched_at INTEGER NOT NULL,
 PRIMARY KEY(user_id,rating_key,watched_at),
 FOREIGN KEY(user_id) REFERENCES floppy_accounts(user_id) ON DELETE CASCADE
 );`)
}

// ErrBusy means another node or request holds the viewer's account.
var ErrBusy = errors.New("floppy: account is busy")

// maxQueued bounds one viewer's outbox while Floppy is unreachable.
const maxQueued = 10000

// TokenStore keeps one Floppy API token per viewer, sealed and bound to its
// row. A working field sealer is mandatory: tokens are never stored in
// cleartext.
type TokenStore struct {
	DB     *sql.DB
	Sealer config.FieldSealer
}

func validateToken(token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return errors.New("floppy: API token required")
	}
	if len(token) > 512 || strings.ContainsAny(token, " \t\r\n") {
		return errors.New("floppy: invalid API token")
	}
	return nil
}

func (s TokenStore) seal(token string, user int64) (string, error) {
	v, err := s.Sealer.SealField(token, "floppy_accounts", "api_token", config.FieldContext(user))
	if err != nil {
		return "", err
	}
	if !config.IsSealed(v) {
		return "", errors.New("floppy: credential sealing is not enabled")
	}
	return v, nil
}

// Save stores or replaces a viewer's token and clears any backoff or
// warning left by the previous one.
func (s TokenStore) Save(ctx context.Context, user int64, token string, now time.Time) error {
	if user <= 0 || s.DB == nil || s.Sealer == nil {
		return errors.New("floppy: account storage unavailable")
	}
	if err := validateToken(token); err != nil {
		return err
	}
	sealed, err := s.seal(strings.TrimSpace(token), user)
	if err != nil {
		return err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockViewer(ctx, s.DB, tx, user); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO floppy_accounts(user_id,api_token) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET api_token=excluded.api_token,backoff_until=0,last_warning='' WHERE floppy_accounts.lease_until<?`, user, sealed, now.UnixMilli())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrBusy
	}
	return tx.Commit()
}

// Load returns the viewer's token. A row that no longer opens (wrong key or
// moved to another viewer) is an error, never a silent empty token.
func (s TokenStore) Load(ctx context.Context, user int64) (string, error) {
	if user <= 0 || s.DB == nil || s.Sealer == nil {
		return "", errors.New("floppy: account storage unavailable")
	}
	var stored string
	if err := s.DB.QueryRowContext(ctx, `SELECT api_token FROM floppy_accounts WHERE user_id=?`, user).Scan(&stored); err != nil {
		return "", err
	}
	if !config.IsSealed(stored) {
		return "", errors.New("floppy: unsealed API token")
	}
	token, _, err := s.Sealer.OpenField(stored, "floppy_accounts", "api_token", config.FieldContext(user))
	if err != nil {
		return "", fmt.Errorf("floppy: cannot open stored API token: %w", err)
	}
	return token, nil
}

// Delete removes a viewer's token and queue under the viewer lock. It is a
// no-op when nothing is stored, and refuses while a lease is held.
func (s TokenStore) Delete(ctx context.Context, user int64) error {
	if user <= 0 || s.DB == nil {
		return errors.New("floppy: account storage unavailable")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockViewer(ctx, s.DB, tx, user); err != nil {
		return err
	}
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM floppy_accounts WHERE user_id=?`, user).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM floppy_accounts WHERE user_id=? AND lease_until<?`, user, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrBusy
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM floppy_outbox WHERE user_id=?`, user); err != nil {
		return err
	}
	return tx.Commit()
}

// Status is what the console shows for one viewer.
type Status struct {
	Connected      bool   `json:"connected"`
	NeedsReconnect bool   `json:"needsReconnect,omitempty"`
	Warning        string `json:"warning,omitempty"`
	BackoffUntil   int64  `json:"backoffUntil,omitempty"`
	LastSent       int64  `json:"lastSent,omitempty"`
	Queued         int    `json:"queued"`
}

// Status reports a viewer's connection and queue. It does not open the
// token, so a key-rotation problem shows up on delivery, not here.
func (s TokenStore) Status(ctx context.Context, user int64) (Status, error) {
	var st Status
	err := s.DB.QueryRowContext(ctx, `SELECT last_warning,backoff_until,last_sent,(SELECT COUNT(*) FROM floppy_outbox WHERE user_id=?) FROM floppy_accounts WHERE user_id=?`, user, user).
		Scan(&st.Warning, &st.BackoffUntil, &st.LastSent, &st.Queued)
	if errors.Is(err, sql.ErrNoRows) {
		return Status{}, nil
	}
	if err != nil {
		return Status{}, err
	}
	st.Connected = true
	st.NeedsReconnect = st.Warning == warnAuthRejected
	return st, nil
}

// AcquireLease reserves a viewer account across nodes for bounded remote
// work. Every later update also checks the lease id, since a paused process
// may wake after losing its reservation.
func (s TokenStore) AcquireLease(ctx context.Context, user int64, now time.Time) (string, error) {
	if user <= 0 || s.DB == nil {
		return "", errors.New("floppy: account storage unavailable")
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(b[:])
	res, err := s.DB.ExecContext(ctx, `UPDATE floppy_accounts SET lease_id=?,lease_until=? WHERE user_id=? AND lease_until<? AND backoff_until<=?`, id, now.Add(90*time.Second).UnixMilli(), user, now.UnixMilli(), now.UnixMilli())
	if err != nil {
		return "", err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", err
	}
	if n != 1 {
		return "", ErrBusy
	}
	return id, nil
}

// ReleaseLease gives the account back if this lease still holds it.
func (s TokenStore) ReleaseLease(ctx context.Context, user int64, id string) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE floppy_accounts SET lease_id='',lease_until=0 WHERE user_id=? AND lease_id=?`, user, id)
	return err
}

func lockViewer(ctx context.Context, db *sql.DB, tx *sql.Tx, user int64) error {
	return store.LockKey(ctx, store.DialectOf(db), tx, fmt.Sprintf("floppy-viewer:%d", user))
}
