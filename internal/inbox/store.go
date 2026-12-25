package inbox

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	_ "modernc.org/sqlite" // pure Go, so the binary builds with CGO_ENABLED=0
)

//go:embed schema.sql
var schema string

var ErrNotFound = errors.New("not found")

type Store struct{ db *sql.DB }

type Event struct {
	SourceID   string
	Host       string
	RawQuery   string
	Header     http.Header
	RawBody    []byte
	RemoteAddr string
}

// Job is a claimed delivery attempt with everything needed to send it.
type Job struct {
	AttemptID int64
	TargetURL string
	RawQuery  string
	Header    http.Header
	RawBody   []byte
}

type Result struct {
	TargetURL    string
	Status       int // 0 if no response was received
	ResponseBody []byte
	Err          error
}

func OpenStore(path string) (*Store, error) {
	q := url.Values{"_pragma": {
		"busy_timeout(5000)",
		"journal_mode(WAL)",
		"synchronous(FULL)", // a 200 to the sender must mean "on disk"
		"foreign_keys(1)",
	}}
	db, err := sql.Open("sqlite", "file:"+(&url.URL{Path: path}).EscapedPath()+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	// SQLite has a single writer anyway; one connection avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// PutSource creates the source or updates its target URL.
func (s *Store) PutSource(ctx context.Context, id, targetURL string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sources (id, target_url, created_at) VALUES (?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET target_url = excluded.target_url`,
		id, targetURL, now())
	return err
}

func (s *Store) SourceExists(ctx context.Context, id string) (bool, error) {
	var ok bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sources WHERE id = ?)`, id).Scan(&ok)
	return ok, err
}

// SaveEvent stores the event and queues its first delivery atomically.
func (s *Store) SaveEvent(ctx context.Context, e Event) (int64, error) {
	headers, err := json.Marshal(e.Header)
	if err != nil {
		return 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	ts := now()
	var id int64
	err = tx.QueryRowContext(ctx, `
		INSERT INTO events (source_id, host, raw_query, headers, raw_body, remote_addr, received_at)
		VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING id`,
		e.SourceID, e.Host, e.RawQuery, string(headers), e.RawBody, e.RemoteAddr, ts).Scan(&id)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO delivery_attempts (event_id, trigger, created_at) VALUES (?, 'ingest', ?)`, id, ts); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

// QueueReplay queues a new delivery of a stored event.
func (s *Store) QueueReplay(ctx context.Context, eventID int64) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO delivery_attempts (event_id, trigger, created_at)
		SELECT id, 'replay', ? FROM events WHERE id = ? RETURNING id`, now(), eventID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	return id, err
}

// RequeueInterrupted puts attempts cut off by a crash or shutdown back in the
// queue. Delivery is therefore at-least-once. Call before starting the worker.
func (s *Store) RequeueInterrupted(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE delivery_attempts SET state = 'pending', started_at = NULL WHERE state = 'in_progress'`)
	return err
}

// ClaimNext marks the oldest pending attempt in_progress and returns it, or
// ErrNotFound if the queue is empty.
func (s *Store) ClaimNext(ctx context.Context) (Job, error) {
	var j Job
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()

	var eventID int64
	err = tx.QueryRowContext(ctx, `
		UPDATE delivery_attempts SET state = 'in_progress', started_at = ?
		WHERE id = (SELECT id FROM delivery_attempts WHERE state = 'pending' ORDER BY id LIMIT 1)
		RETURNING id, event_id`, now()).Scan(&j.AttemptID, &eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	if err != nil {
		return j, err
	}
	var headers string
	err = tx.QueryRowContext(ctx, `
		SELECT s.target_url, e.raw_query, e.headers, e.raw_body
		FROM events e JOIN sources s ON s.id = e.source_id WHERE e.id = ?`, eventID).
		Scan(&j.TargetURL, &j.RawQuery, &headers, &j.RawBody)
	if err != nil {
		return j, err
	}
	if err := json.Unmarshal([]byte(headers), &j.Header); err != nil {
		return j, err
	}
	return j, tx.Commit()
}

func (s *Store) Finish(ctx context.Context, attemptID int64, r Result) error {
	state := "failed"
	if r.Err == nil && r.Status >= 200 && r.Status < 300 {
		state = "succeeded"
	}
	var errText sql.NullString
	if r.Err != nil {
		errText = sql.NullString{String: r.Err.Error(), Valid: true}
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE delivery_attempts
		SET state = ?, finished_at = ?, target_url = ?, response_status = ?, response_body = ?, error = ?
		WHERE id = ?`,
		state, now(), r.TargetURL, sql.NullInt64{Int64: int64(r.Status), Valid: r.Status != 0},
		r.ResponseBody, errText, attemptID)
	return err
}

func now() int64 { return time.Now().UnixMilli() }
