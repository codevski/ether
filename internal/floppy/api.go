// Package floppy sends each viewer's completed plays to a self-hosted Floppy
// instance (https://github.com/dannyvfilms/Floppy), a media tracker that can
// stand in for Trakt.
//
// The owner sets the Floppy server address once; each viewer pastes their
// own Floppy API token (Settings → Access & Tokens in Floppy). Delivery is
// export-only: completions are queued in a durable outbox and posted to
// Floppy's generic scrobble endpoint by a leader-only loop.
package floppy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/egress"
	"github.com/braedonsaunders/ether/internal/httpclient"
)

// ScrobblePath is Floppy's generic scrobble endpoint (src/api/fork_urls.py).
const ScrobblePath = "/api/v1/scrobble/"

// HTTPError exposes status, Floppy's error code and Retry-After without
// copying upstream bodies into logs.
type HTTPError struct {
	Status     int
	Code       string
	RetryAfter string
	// FromFloppy is true when the body was Floppy's JSON error envelope
	// ({"detail": ...}), as opposed to a page from some other server at a
	// mistyped address.
	FromFloppy bool
}

func (e *HTTPError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("floppy: HTTP %d (%s)", e.Status, e.Code)
	}
	return fmt.Sprintf("floppy: HTTP %d", e.Status)
}

// Client talks to one Floppy server with a viewer's API token, sent as
// `Authorization: Bearer`.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NormalizeBaseURL trims whitespace and trailing slashes, and drops a
// pasted `/api/v1` suffix so either form of the address works.
func NormalizeBaseURL(raw string) string {
	base := strings.TrimRight(strings.TrimSpace(raw), "/")
	base = strings.TrimSuffix(base, "/api/v1")
	return strings.TrimRight(base, "/")
}

// ValidBaseURL reports whether raw is an http(s) URL with a host and no
// embedded credentials, query or fragment.
func ValidBaseURL(raw string) bool {
	u, err := url.Parse(NormalizeBaseURL(raw))
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" &&
		u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

// ErrNotConfigured means the owner has not set a Floppy server address.
var ErrNotConfigured = errors.New("floppy: server address not configured")

func (c Client) request(ctx context.Context, method, path, token string, body any, idempotencyKey string) error {
	if strings.TrimSpace(token) == "" {
		return errors.New("floppy: credentials unavailable")
	}
	base := NormalizeBaseURL(c.BaseURL)
	if base == "" || !ValidBaseURL(base) {
		return ErrNotConfigured
	}
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, base+path, payload)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", httpclient.UserAgent())
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	hc := c.HTTP
	if hc == nil {
		hc = egress.Client(egress.CapMetadata, 30*time.Second)
	}
	// Never follow redirects: the token must reach only the configured host.
	safe := *hc
	safe.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := safe.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			return fmt.Errorf("floppy: %s %s: %w", uerr.Op, req.URL.Path, uerr.Err)
		}
		return errors.New("floppy: request failed")
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var envelope struct {
			Detail json.RawMessage `json:"detail"`
			Code   string          `json:"code"`
		}
		fromFloppy := json.Unmarshal(data, &envelope) == nil && len(envelope.Detail) > 0
		return &HTTPError{Status: resp.StatusCode, Code: envelope.Code, RetryAfter: resp.Header.Get("Retry-After"), FromFloppy: fromFloppy}
	}
	return nil
}
