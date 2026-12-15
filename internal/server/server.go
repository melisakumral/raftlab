// Package server hosts the raftlab dashboard: the embedded UI, a JSON API,
// a server-sent event stream with live cluster frames, and token-guarded
// controls that crash, restart and partition the simulated servers.
package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/melisakumral/raftlab/internal/cluster"
	"github.com/melisakumral/raftlab/internal/trace"
)

// TokenHeader carries the access token on API requests.
const TokenHeader = "X-Raftlab-Token" // #nosec G101 -- a header name, not a secret

// Config configures a Server.
type Config struct {
	Addr        string
	Token       string // random when empty
	AllowRemote bool
	Session     *Session
	Tick        time.Duration // simulation and stream interval (default 120ms)
	Logger      *slog.Logger
}

// Server is the dashboard server.
type Server struct {
	cfg  Config
	mu   sync.Mutex
	subs map[chan []byte]struct{}
}

// New validates the configuration.
func New(cfg Config) (*Server, error) {
	if cfg.Session == nil {
		return nil, errors.New("server: no session")
	}
	if err := CheckBind(cfg.Addr, cfg.AllowRemote); err != nil {
		return nil, err
	}
	if cfg.Token == "" {
		t, err := NewToken()
		if err != nil {
			return nil, err
		}
		cfg.Token = t
	}
	if cfg.Tick <= 0 {
		cfg.Tick = 120 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return &Server{cfg: cfg, subs: map[chan []byte]struct{}{}}, nil
}

// Token returns the access token.
func (s *Server) Token() string { return s.cfg.Token }

// NewToken returns a random 128-bit hex token.
func NewToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// CheckBind refuses non-loopback listen addresses unless allowRemote is set.
func CheckBind(addr string, allowRemote bool) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen address %q: %w", addr, err)
	}
	if allowRemote || host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("refusing to listen on %q: the dashboard binds to loopback only; pass -allow-remote to expose it", addr)
	}
	return nil
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, err := fs.Sub(uiFS, "ui")
	if err != nil {
		panic(err) // the embedded tree is fixed at build time
	}
	mux.Handle("GET /", http.FileServer(http.FS(sub)))
	mux.Handle("GET /api/state", s.guard(http.HandlerFunc(s.handleState)))
	mux.Handle("GET /api/records", s.guard(http.HandlerFunc(s.handleRecords)))
	mux.Handle("GET /api/frame", s.guard(http.HandlerFunc(s.handleFrame)))
	mux.Handle("GET /api/export", s.guard(http.HandlerFunc(s.handleExport)))
	mux.Handle("GET /api/events", s.guard(http.HandlerFunc(s.handleEvents)))
	mux.Handle("POST /api/control", s.guardWrite(http.HandlerFunc(s.handleControl)))
	return headers(mux)
}

func headers(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-cache")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) tokenOK(got string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.Token)) == 1
}

func headerToken(r *http.Request) string {
	if got := r.Header.Get(TokenHeader); got != "" {
		return got
	}
	if a := r.Header.Get("Authorization"); strings.HasPrefix(a, "Bearer ") {
		return strings.TrimPrefix(a, "Bearer ")
	}
	return ""
}

// guard accepts the token from a header or, for EventSource and download
// links which cannot set headers, from the token query parameter.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := headerToken(r)
		if got == "" {
			got = r.URL.Query().Get("token")
		}
		if !s.tokenOK(got) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or wrong token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// guardWrite protects state-changing requests: the token must come in a
// header (never the URL) and the body must be JSON, so a cross-site form
// cannot trigger it.
func (s *Server) guardWrite(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.tokenOK(headerToken(r)) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "control requests need the token header"})
			return
		}
		if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "send application/json"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.cfg.Session.State())
}

func intParam(r *http.Request, name string, def, lo, hi int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil {
		return def
	}
	return max(lo, min(hi, v))
}

func (s *Server) handleRecords(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	kinds, err := trace.ParseKinds(q.Get("kinds"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	f := trace.All()
	f.Kinds = kinds
	f.Heartbeats = q.Get("heartbeats") == "1"
	f.Node = intParam(r, "node", 0, 0, cluster.MaxNodes) - 1
	offset := intParam(r, "offset", 0, 0, 1<<30)
	limit := intParam(r, "limit", 200, 1, 1000)
	recs, total := s.cfg.Session.Records(f, offset, limit)
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "offset": offset, "records": recs})
}

func (s *Server) handleFrame(w http.ResponseWriter, r *http.Request) {
	seq, err := strconv.Atoi(r.URL.Query().Get("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "seq must be an event number"})
		return
	}
	snap, rec, err := s.cfg.Session.ReplayFrame(seq)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"record": rec, "snapshot": snap})
}

func (s *Server) handleExport(w http.ResponseWriter, _ *http.Request) {
	e := s.cfg.Session.Export()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="raftlab-%s-seed%d.json"`, e.Spec.Name, e.Spec.Seed))
	_ = cluster.WriteExport(w, e)
}

func (s *Server) handleControl(w http.ResponseWriter, r *http.Request) {
	var ctl Control
	dec := json.NewDecoder(io.LimitReader(r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ctl); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json: " + err.Error()})
		return
	}
	if err := s.cfg.Session.Apply(ctl); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.cfg.Logger.Info("control", "action", ctl.Action, "node", ctl.Node)
	s.publish()
	writeJSON(w, http.StatusOK, map[string]string{"ok": ctl.Action})
}

func (s *Server) frameMessage() []byte {
	b, err := json.Marshal(s.cfg.Session.Frame())
	if err != nil {
		return nil
	}
	return []byte("event: frame\ndata: " + string(b) + "\n\n")
}

// publish sends the current frame to every stream subscriber.
func (s *Server) publish() {
	msg := s.frameMessage()
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- msg:
		default: // a slow client skips a frame and gets the next
		}
	}
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Connection", "keep-alive")
	ch := make(chan []byte, 4)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()
	_, _ = io.WriteString(w, "retry: 2000\n")
	_, _ = w.Write(s.frameMessage())
	fl.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			_, _ = w.Write(msg)
			fl.Flush()
		}
	}
}

// Simulate advances the session on every tick and streams a frame. It
// returns when ctx is done.
func (s *Server) Simulate(ctx context.Context) {
	t := time.NewTicker(s.cfg.Tick)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			wall := float64(now.Sub(last).Milliseconds())
			last = now
			// After a long stall (laptop sleep) do not jump far ahead.
			wall = min(wall, 4*float64(s.cfg.Tick.Milliseconds()))
			if s.cfg.Session.Advance(wall) {
				s.publish()
			}
		}
	}
}

// Serve serves on ln until ctx is cancelled.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go s.Simulate(ctx)
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		shut, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
		return nil
	}
}
