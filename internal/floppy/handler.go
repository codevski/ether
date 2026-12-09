package floppy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/frontend/kit/route"
)

// HandlerDeps are provided by the owner-authenticated admin API, which
// enforces authentication. Viewer confirms an id names a current viewer.
type HandlerDeps struct {
	Tokens  *TokenStore
	Viewer  func(context.Context, int64) bool
	Enabled func() bool
}

// Handler serves /{user}/status, /{user}/connect and /{user}/disconnect.
func Handler(d HandlerDeps) http.Handler {
	mux := &route.Mux{}
	run := func(w http.ResponseWriter, r *http.Request, op string) {
		user, err := strconv.ParseInt(r.PathValue("user"), 10, 64)
		if err != nil || user <= 0 || d.Viewer == nil || !d.Viewer(r.Context(), user) {
			http.Error(w, "viewer not found", http.StatusNotFound)
			return
		}
		if d.Tokens == nil || d.Enabled == nil {
			http.Error(w, "integration unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		var result any
		switch op {
		case "status":
			result, err = d.Tokens.Status(r.Context(), user)
		case "connect":
			if !d.Enabled() {
				http.Error(w, "integration disabled", http.StatusConflict)
				return
			}
			var body struct {
				APIToken string `json:"apiToken"`
			}
			if err = json.NewDecoder(io.LimitReader(r.Body, 8192)).Decode(&body); err != nil {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			if err = validateToken(body.APIToken); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err = d.Tokens.Save(r.Context(), user, strings.TrimSpace(body.APIToken), time.Now()); err != nil {
				break
			}
			result = map[string]bool{"connected": true}
		case "disconnect":
			err = d.Tokens.Delete(r.Context(), user)
			result = map[string]bool{"connected": false}
		}
		if err != nil {
			code := http.StatusBadGateway
			if errors.Is(err, ErrBusy) {
				code = http.StatusConflict
			}
			http.Error(w, http.StatusText(code), code)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	}
	mux.HandleFunc("GET /{user}/status", func(w http.ResponseWriter, r *http.Request) { run(w, r, "status") })
	mux.HandleFunc("POST /{user}/connect", func(w http.ResponseWriter, r *http.Request) { run(w, r, "connect") })
	mux.HandleFunc("POST /{user}/disconnect", func(w http.ResponseWriter, r *http.Request) { run(w, r, "disconnect") })
	return mux
}
