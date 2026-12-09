package floppy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

// ErrUnsupported marks a play Floppy cannot resolve or will never accept;
// retrying it cannot succeed, so the caller drops it.
var ErrUnsupported = errors.New("floppy: play unsupported")

// StopPayload builds the body of a completed play for Floppy's scrobble
// endpoint. Only identities Ether's native movie and episode keys carry
// unambiguously are sent: a movie's TMDB id, or an episode's show TMDB id
// with TMDB season/episode numbering. Shows, seasons and allocated
// (non-TMDB) titles are rejected.
//
// Floppy records a watch only for action "stop"; "completed" makes that
// explicit instead of relying on its position heuristic, and "played_at"
// keeps the original time for plays delivered late.
func StopPayload(key core.RatingKey, at time.Time) (map[string]any, error) {
	if !key.Valid() || key.TMDB() <= 0 || at.IsZero() {
		return nil, errors.New("floppy: unsupported play identity or timestamp")
	}
	body := map[string]any{
		"action":    "stop",
		"ids":       map[string]any{"tmdb": strconv.FormatInt(key.TMDB(), 10)},
		"completed": true,
		"played_at": at.UTC().Format(time.RFC3339),
	}
	switch key.Kind() {
	case core.KindMovie:
		body["media_type"] = "movie"
	case core.KindEpisode:
		if key.Episode() <= 0 {
			return nil, errors.New("floppy: unsupported episode number")
		}
		body["media_type"] = "episode"
		body["season_number"] = key.Season()
		body["episode_number"] = key.Episode()
		// Ether's episode keys use TMDB numbering.
		body["coordinate_source"] = "tmdb"
	default:
		return nil, errors.New("floppy: unsupported play identity")
	}
	return body, nil
}

// idempotencyKey names one queued play, so a re-sent stop after an
// uncertain response is recognised by Floppy instead of counted twice.
func idempotencyKey(user int64, key core.RatingKey, at time.Time) string {
	return fmt.Sprintf("ether-%d-%d-%d", user, int64(key), at.UTC().Unix())
}

// PushPlay sends one completed play. A 400 (malformed for Floppy), 404
// (Floppy cannot resolve the title) or 409 (ambiguous episode) answered by
// Floppy itself is reported as ErrUnsupported. The same statuses from
// something else (a wrong server address) stay *HTTPError, so the play is
// kept and retried once the address is fixed.
func (c Client) PushPlay(ctx context.Context, token string, user int64, key core.RatingKey, at time.Time) error {
	body, err := StopPayload(key, at)
	if err != nil {
		return ErrUnsupported
	}
	err = c.request(ctx, http.MethodPost, ScrobblePath, token, body, idempotencyKey(user, key, at))
	var h *HTTPError
	if errors.As(err, &h) && h.FromFloppy {
		switch h.Status {
		case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity:
			return fmt.Errorf("%w: %v", ErrUnsupported, h)
		}
	}
	return err
}
