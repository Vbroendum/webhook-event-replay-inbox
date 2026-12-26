package inbox

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
)

//go:embed web
var webFiles embed.FS

const maxBody = 25 << 20 // GitHub's documented payload cap

var sourceID = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

type Server struct {
	store *Store
	wake  func()
}

func NewServer(store *Store, wake func()) *Server { return &Server{store, wake} }

// Ingest is the only handler that should be reachable from the internet.
func (s *Server) Ingest() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /in/{source_id}", s.ingest)
	return mux
}

// Admin has no authentication and exposes stored payloads: keep it private.
func (s *Server) Admin() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /sources", s.listSources)
	mux.HandleFunc("PUT /sources/{source_id}", s.putSource)
	mux.HandleFunc("GET /events", s.listEvents)
	mux.HandleFunc("GET /events/{id}", s.getEvent)
	mux.HandleFunc("GET /events/{id}/body", s.getBody)
	mux.HandleFunc("POST /events/{id}/replay", s.replay)
	web, err := fs.Sub(webFiles, "web")
	if err != nil {
		panic(err) // the path is fixed at compile time
	}
	mux.Handle("GET /", http.FileServerFS(web))
	// Stops other websites from triggering replays through the user's browser.
	return secureHeaders(http.NewCrossOriginProtection().Handler(mux))
}

// secureHeaders limits the damage if a payload is ever rendered as markup.
func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; "+
			"connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) listSources(w http.ResponseWriter, r *http.Request) {
	sources, err := s.store.Sources(r.Context())
	if err != nil {
		internalError(w, "list sources", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": sources})
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, before := 50, int64(0)
	var err error
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > 200 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
	}
	if v := q.Get("before"); v != "" {
		if before, err = strconv.ParseInt(v, 10, 64); err != nil || before < 1 {
			writeError(w, http.StatusBadRequest, "before must be an event id")
			return
		}
	}
	// One extra row tells whether there is another page.
	events, err := s.store.Events(r.Context(), q.Get("source_id"), before, limit+1)
	if err != nil {
		internalError(w, "list events", err)
		return
	}
	more := len(events) > limit
	if more {
		events = events[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events, "has_more": more})
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	id, ok := eventID(w, r)
	if !ok {
		return
	}
	e, err := s.store.Event(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown event")
		return
	}
	if err != nil {
		internalError(w, "get event", err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

// getBody always downloads: a payload shown inline could run scripts here.
func (s *Server) getBody(w http.ResponseWriter, r *http.Request) {
	id, ok := eventID(w, r)
	if !ok {
		return
	}
	body, err := s.store.RawBody(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown event")
		return
	}
	if err != nil {
		internalError(w, "get body", err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="event-%d.bin"`, id))
	w.Write(body)
}

func eventID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid event id")
		return 0, false
	}
	return id, true
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("source_id")
	ok, err := s.store.SourceExists(r.Context(), id)
	if err != nil {
		internalError(w, "look up source", err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "unknown source")
		return
	}

	// Read the bytes as-is. Never parse and re-encode JSON here: any change in
	// whitespace or key order breaks the sender's HMAC signature.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "could not read body")
		return
	}

	// Headers are stored as received; hop-by-hop ones are removed on delivery.
	eventID, err := s.store.SaveEvent(r.Context(), Event{
		SourceID:   id,
		Host:       r.Host,
		RawQuery:   r.URL.RawQuery,
		Header:     r.Header,
		RawBody:    body,
		RemoteAddr: r.RemoteAddr,
	})
	if err != nil {
		// Not stored, so don't acknowledge it: the sender should retry.
		internalError(w, "save event", err)
		return
	}
	s.wake()
	writeJSON(w, http.StatusOK, map[string]any{"event_id": eventID})
}

func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	id, ok := eventID(w, r)
	if !ok {
		return
	}
	attemptID, err := s.store.QueueReplay(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown event")
		return
	}
	if err != nil {
		internalError(w, "queue replay", err)
		return
	}
	s.wake()
	writeJSON(w, http.StatusAccepted, map[string]any{"event_id": id, "attempt_id": attemptID})
}

func (s *Server) putSource(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("source_id")
	if !sourceID.MatchString(id) {
		writeError(w, http.StatusBadRequest, "source id must match "+sourceID.String())
		return
	}
	var in struct {
		TargetURL string `json:"target_url"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	u, err := url.Parse(in.TargetURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		writeError(w, http.StatusBadRequest, "target_url must be an absolute http(s) URL")
		return
	}
	if err := s.store.PutSource(r.Context(), id, in.TargetURL); err != nil {
		internalError(w, "save source", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "target_url": in.TargetURL})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func internalError(w http.ResponseWriter, what string, err error) {
	slog.Error(what, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}
