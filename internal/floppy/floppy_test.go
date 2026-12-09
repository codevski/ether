package floppy

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/state"
	"github.com/braedonsaunders/ether/internal/store"
)

type testSealer struct{}

func (testSealer) SealField(p string, parts ...string) (string, error) {
	return "ether-sealed:v2:" + strings.Join(parts, "|") + ":" + p, nil
}

func (testSealer) OpenField(p string, parts ...string) (string, bool, error) {
	prefix := "ether-sealed:v2:" + strings.Join(parts, "|") + ":"
	if !strings.HasPrefix(p, prefix) {
		return "", false, errors.New("wrong context")
	}
	return strings.TrimPrefix(p, prefix), false, nil
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.OpenPath(context.Background(), filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestBaseURL(t *testing.T) {
	for raw, want := range map[string]string{
		" http://floppy.lan:8000/ ":         "http://floppy.lan:8000",
		"https://floppy.example.com/api/v1/": "https://floppy.example.com",
		"http://10.0.0.5:8000/sub":           "http://10.0.0.5:8000/sub",
	} {
		if got := NormalizeBaseURL(raw); got != want {
			t.Errorf("NormalizeBaseURL(%q) = %q, want %q", raw, got, want)
		}
		if !ValidBaseURL(raw) {
			t.Errorf("ValidBaseURL(%q) = false", raw)
		}
	}
	for _, bad := range []string{"", "floppy.lan", "ftp://floppy.lan", "http://user:pw@floppy.lan", "http://floppy.lan/?x=1"} {
		if ValidBaseURL(bad) {
			t.Errorf("ValidBaseURL(%q) = true", bad)
		}
	}
}

func TestStopPayload(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	movie, err := StopPayload(core.MovieKey(603), at)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(movie)
	for _, want := range []string{`"action":"stop"`, `"media_type":"movie"`, `"ids":{"tmdb":"603"}`, `"completed":true`, `"played_at":"2026-01-02T03:04:05Z"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("movie payload %s missing %s", b, want)
		}
	}
	ep, err := StopPayload(core.EpisodeKey(1399, 2, 3), at)
	if err != nil {
		t.Fatal(err)
	}
	b, _ = json.Marshal(ep)
	for _, want := range []string{`"media_type":"episode"`, `"ids":{"tmdb":"1399"}`, `"season_number":2`, `"episode_number":3`, `"coordinate_source":"tmdb"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("episode payload %s missing %s", b, want)
		}
	}
	for _, key := range []core.RatingKey{core.ShowKey(1399), 0} {
		if _, err := StopPayload(key, at); err == nil {
			t.Errorf("StopPayload(%v) accepted a non-playable key", key)
		}
	}
	if _, err := StopPayload(core.MovieKey(603), time.Time{}); err == nil {
		t.Error("StopPayload accepted a zero time")
	}
}

func TestOutboxDeduplicatesAndIgnoresImports(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	s := TokenStore{DB: db, Sealer: testSealer{}}
	if err := s.Save(ctx, 1, "token-1", time.Now()); err != nil {
		t.Fatal(err)
	}
	ev := state.Event{UserID: 1, Kind: state.EventCompleted, Key: core.MovieKey(123), At: time.Now()}
	for i := 0; i < 2; i++ {
		if err := Enqueue(ctx, db, ev); err != nil {
			t.Fatal(err)
		}
	}
	imported := ev
	imported.Imported, imported.Key = true, core.MovieKey(124)
	unlinked := ev
	unlinked.UserID = 2
	progress := ev
	progress.Kind, progress.Key = state.EventProgress, core.MovieKey(125)
	for _, e := range []state.Event{imported, unlinked, progress} {
		if err := Enqueue(ctx, db, e); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM floppy_outbox`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("queued %d err %v, want 1", n, err)
	}
	if err := s.Delete(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM floppy_outbox`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("queued after disconnect %d err %v, want 0", n, err)
	}
}

func TestTokenIsSealedAndBoundToViewer(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	s := TokenStore{DB: db, Sealer: testSealer{}}
	if err := s.Save(ctx, 7, "secret-token", time.Now()); err != nil {
		t.Fatal(err)
	}
	var stored string
	if err := db.QueryRow(`SELECT api_token FROM floppy_accounts WHERE user_id=7`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored == "secret-token" {
		t.Fatal("token stored in cleartext")
	}
	if got, err := s.Load(ctx, 7); err != nil || got != "secret-token" {
		t.Fatalf("Load = %q, %v", got, err)
	}
	if _, err := db.Exec(`INSERT INTO floppy_accounts(user_id,api_token) VALUES(8,?)`, stored); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(ctx, 8); err == nil {
		t.Fatal("a token copied to another viewer opened")
	}
	for _, bad := range []string{"", "has space"} {
		if err := s.Save(ctx, 7, bad, time.Now()); err == nil {
			t.Errorf("Save(%q) accepted", bad)
		}
	}
}

type fakeFloppy struct {
	mu       sync.Mutex
	bodies   []map[string]any
	keys     []string
	auth     []string
	status   int
	response string
}

func (f *fakeFloppy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method != http.MethodPost || r.URL.Path != ScrobblePath {
		http.NotFound(w, r)
		return
	}
	b, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(b, &body)
	f.bodies = append(f.bodies, body)
	f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	status := f.status
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	resp := f.response
	if resp == "" {
		resp = `{"detail":"accepted"}`
	}
	_, _ = io.WriteString(w, resp)
}

func newService(t *testing.T, base string) (Service, *sql.DB) {
	t.Helper()
	db := openTestDB(t)
	tokens := TokenStore{DB: db, Sealer: testSealer{}}
	if err := tokens.Save(context.Background(), 1, "token-1", time.Now()); err != nil {
		t.Fatal(err)
	}
	return Service{Client: Client{BaseURL: base}, Tokens: tokens}, db
}

func queued(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM floppy_outbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func warning(t *testing.T, db *sql.DB) (string, int64) {
	t.Helper()
	var w string
	var backoff int64
	if err := db.QueryRow(`SELECT last_warning,backoff_until FROM floppy_accounts WHERE user_id=1`).Scan(&w, &backoff); err != nil {
		t.Fatal(err)
	}
	return w, backoff
}

func TestFlushDeliversOldestFirstWithBearerAndIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	fake := &fakeFloppy{}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	svc, db := newService(t, srv.URL+"/api/v1/")
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, ev := range []state.Event{
		{UserID: 1, Kind: state.EventCompleted, Key: core.EpisodeKey(1399, 1, 2), At: base.Add(time.Hour)},
		{UserID: 1, Kind: state.EventScrobble, Key: core.MovieKey(603), At: base},
	} {
		if err := Enqueue(ctx, db, ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Flush(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if n := queued(t, db); n != 0 {
		t.Fatalf("queued after flush = %d", n)
	}
	if len(fake.bodies) != 2 || fake.bodies[0]["media_type"] != "movie" || fake.bodies[1]["media_type"] != "episode" {
		t.Fatalf("delivered %v, want movie then episode", fake.bodies)
	}
	if fake.auth[0] != "Bearer token-1" {
		t.Fatalf("Authorization = %q", fake.auth[0])
	}
	if fake.keys[0] == "" || fake.keys[0] == fake.keys[1] {
		t.Fatalf("idempotency keys %v must be present and distinct", fake.keys)
	}
	if again := idempotencyKey(1, core.MovieKey(603), base); again != fake.keys[0] {
		t.Fatalf("idempotency key not stable: %q vs %q", again, fake.keys[0])
	}
}

func TestFlushDropsUnresolvableTitle(t *testing.T) {
	ctx := context.Background()
	fake := &fakeFloppy{status: http.StatusNotFound, response: `{"detail":"Could not resolve media.","code":"MEDIA_NOT_FOUND"}`}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	svc, db := newService(t, srv.URL)
	if err := Enqueue(ctx, db, state.Event{UserID: 1, Kind: state.EventCompleted, Key: core.MovieKey(1), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Flush(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if n := queued(t, db); n != 0 {
		t.Fatalf("unresolvable play still queued (%d)", n)
	}
	if w, _ := warning(t, db); w != warnNotFound {
		t.Fatalf("warning = %q, want %q", w, warnNotFound)
	}
}

func TestFlushKeepsPlaysWhenAddressIsNotFloppy(t *testing.T) {
	ctx := context.Background()
	// A plain 404 page: some other server answered at a mistyped address.
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	svc, db := newService(t, srv.URL)
	if err := Enqueue(ctx, db, state.Event{UserID: 1, Kind: state.EventCompleted, Key: core.MovieKey(1), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Flush(ctx, 1); err == nil {
		t.Fatal("Flush succeeded against a non-Floppy server")
	}
	if n := queued(t, db); n != 1 {
		t.Fatalf("play dropped on a bad address (queued %d)", n)
	}
	if w, backoff := warning(t, db); w != warnBadAddress || backoff <= time.Now().UnixMilli() {
		t.Fatalf("warning %q backoff %d, want %q in the future", w, backoff, warnBadAddress)
	}
}

func TestFlushParksRejectedTokenUntilReconnect(t *testing.T) {
	ctx := context.Background()
	fake := &fakeFloppy{status: http.StatusUnauthorized, response: `{"detail":"Invalid token"}`}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	svc, db := newService(t, srv.URL)
	if err := Enqueue(ctx, db, state.Event{UserID: 1, Kind: state.EventCompleted, Key: core.MovieKey(1), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Flush(ctx, 1); err == nil {
		t.Fatal("Flush succeeded with a rejected token")
	}
	st, err := svc.Tokens.Status(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !st.NeedsReconnect || st.Queued != 1 || st.BackoffUntil < time.Now().Add(300*24*time.Hour).UnixMilli() {
		t.Fatalf("status %+v, want parked and needing reconnect", st)
	}
	if _, err := svc.Tokens.AcquireLease(ctx, 1, time.Now()); !errors.Is(err, ErrBusy) {
		t.Fatalf("lease during backoff = %v, want ErrBusy", err)
	}
	// Pasting a new token clears the backoff and keeps the queue.
	if err := svc.Tokens.Save(ctx, 1, "token-2", time.Now()); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.status, fake.response = 0, ""
	fake.mu.Unlock()
	if err := svc.Flush(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if n := queued(t, db); n != 0 {
		t.Fatalf("queued after reconnect = %d", n)
	}
	if w, _ := warning(t, db); w != "" {
		t.Fatalf("warning after reconnect = %q", w)
	}
}

func TestFlushWithoutAddressBacksOff(t *testing.T) {
	ctx := context.Background()
	svc, db := newService(t, "")
	if err := Enqueue(ctx, db, state.Event{UserID: 1, Kind: state.EventCompleted, Key: core.MovieKey(1), At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Flush(ctx, 1); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Flush = %v, want ErrNotConfigured", err)
	}
	if w, _ := warning(t, db); w != warnNotConfigured {
		t.Fatalf("warning = %q", w)
	}
	if n := queued(t, db); n != 1 {
		t.Fatalf("queued %d, want 1", n)
	}
}

func TestHandlerConnectStatusDisconnect(t *testing.T) {
	db := openTestDB(t)
	tokens := &TokenStore{DB: db, Sealer: testSealer{}}
	enabled := true
	h := Handler(HandlerDeps{Tokens: tokens, Enabled: func() bool { return enabled }, Viewer: func(_ context.Context, id int64) bool { return id == 3 }})
	do := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	if w := do("GET", "/4/status", ""); w.Code != http.StatusNotFound {
		t.Fatalf("unknown viewer status = %d", w.Code)
	}
	if w := do("POST", "/3/connect", `{"apiToken":""}`); w.Code != http.StatusBadRequest {
		t.Fatalf("empty token connect = %d", w.Code)
	}
	if w := do("POST", "/3/connect", `{"apiToken":" tok "}`); w.Code != http.StatusOK {
		t.Fatalf("connect = %d %s", w.Code, w.Body)
	}
	if w := do("GET", "/3/status", ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"connected":true`) {
		t.Fatalf("status = %d %s", w.Code, w.Body)
	}
	if w := do("POST", "/3/disconnect", ""); w.Code != http.StatusOK {
		t.Fatalf("disconnect = %d", w.Code)
	}
	if w := do("GET", "/3/status", ""); !strings.Contains(w.Body.String(), `"connected":false`) {
		t.Fatalf("status after disconnect = %s", w.Body)
	}
	enabled = false
	if w := do("POST", "/3/connect", `{"apiToken":"tok"}`); w.Code != http.StatusConflict {
		t.Fatalf("connect while disabled = %d", w.Code)
	}
}
