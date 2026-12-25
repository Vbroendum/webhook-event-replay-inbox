package inbox

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
)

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
	mux.HandleFunc("PUT /sources/{source_id}", s.putSource)
	mux.HandleFunc("POST /events/{id}/replay", s.replay)
	// Stops other websites from triggering replays through the user's browser.
	return http.NewCrossOriginProtection().Handler(mux)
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
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid event id")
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
