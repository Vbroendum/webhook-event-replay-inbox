package inbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

// maxPreview caps the body text returned with an event. The full body is
// always available from GET /events/{id}/body.
const maxPreview = 256 << 10

type SourceView struct {
	ID        string `json:"id"`
	TargetURL string `json:"target_url"`
	CreatedAt int64  `json:"created_at"`
}

// EventSummary describes an event and its newest delivery attempt.
type EventSummary struct {
	ID             int64  `json:"id"`
	SourceID       string `json:"source_id"`
	ReceivedAt     int64  `json:"received_at"`
	BodySize       int64  `json:"body_size"`
	Status         string `json:"status"`
	Trigger        string `json:"trigger"`
	ResponseStatus *int64 `json:"response_status"`
}

type EventDetail struct {
	EventSummary
	Host          string              `json:"host"`
	RawQuery      string              `json:"raw_query"`
	RemoteAddr    string              `json:"remote_addr"`
	Headers       map[string][]string `json:"headers"`
	Body          *string             `json:"body"` // null if not valid UTF-8
	BodyTruncated bool                `json:"body_truncated"`
	Attempts      []AttemptView       `json:"attempts"` // newest first
}

type AttemptView struct {
	ID             int64   `json:"id"`
	Trigger        string  `json:"trigger"`
	State          string  `json:"state"`
	AvailableAt    int64   `json:"available_at"`
	StartedAt      *int64  `json:"started_at"`
	FinishedAt     *int64  `json:"finished_at"`
	TargetURL      *string `json:"target_url"`
	ResponseStatus *int64  `json:"response_status"`
	ResponseBody   string  `json:"response_body"`
	Error          *string `json:"error"`
}

func (s *Store) Sources(ctx context.Context) ([]SourceView, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, target_url, created_at FROM sources ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SourceView{}
	for rows.Next() {
		var v SourceView
		if err := rows.Scan(&v.ID, &v.TargetURL, &v.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

const summaryQuery = `
	SELECT e.id, e.source_id, e.received_at, length(e.raw_body), a.state, a.trigger, a.response_status
	FROM events e
	JOIN delivery_attempts a ON a.id = (SELECT max(id) FROM delivery_attempts WHERE event_id = e.id)
	WHERE `

func (e *EventSummary) scan(row interface{ Scan(...any) error }) error {
	return row.Scan(&e.ID, &e.SourceID, &e.ReceivedAt, &e.BodySize, &e.Status, &e.Trigger, &e.ResponseStatus)
}

// Events lists events newest first. An empty sourceID means all sources, and
// before = 0 means from the newest.
func (s *Store) Events(ctx context.Context, sourceID string, before int64, limit int) ([]EventSummary, error) {
	where, args := "1", []any{}
	if sourceID != "" {
		where += " AND e.source_id = ?"
		args = append(args, sourceID)
	}
	if before > 0 {
		where += " AND e.id < ?"
		args = append(args, before)
	}
	rows, err := s.db.QueryContext(ctx, summaryQuery+where+" ORDER BY e.id DESC LIMIT ?", append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []EventSummary{}
	for rows.Next() {
		var e EventSummary
		if err := e.scan(rows); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Event(ctx context.Context, id int64) (EventDetail, error) {
	var e EventDetail
	// One transaction, so the summary and the attempts agree.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return e, err
	}
	defer tx.Rollback()

	err = e.scan(tx.QueryRowContext(ctx, summaryQuery+"e.id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	if err != nil {
		return e, err
	}
	var headers string
	var preview []byte
	err = tx.QueryRowContext(ctx, `
		SELECT host, raw_query, remote_addr, headers, substr(raw_body, 1, ?) FROM events WHERE id = ?`,
		maxPreview, id).Scan(&e.Host, &e.RawQuery, &e.RemoteAddr, &headers, &preview)
	if err != nil {
		return e, err
	}
	if err := json.Unmarshal([]byte(headers), &e.Headers); err != nil {
		return e, err
	}
	e.BodyTruncated = e.BodySize > int64(len(preview))
	if e.BodyTruncated {
		preview = trimPartialRune(preview)
	}
	if utf8.Valid(preview) {
		text := string(preview)
		e.Body = &text
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, trigger, state, available_at, started_at, finished_at, target_url, response_status, response_body, error
		FROM delivery_attempts WHERE event_id = ? ORDER BY id DESC`, id)
	if err != nil {
		return e, err
	}
	defer rows.Close()
	for rows.Next() {
		var a AttemptView
		var body []byte
		if err := rows.Scan(&a.ID, &a.Trigger, &a.State, &a.AvailableAt, &a.StartedAt, &a.FinishedAt,
			&a.TargetURL, &a.ResponseStatus, &body, &a.Error); err != nil {
			return e, err
		}
		a.ResponseBody = strings.ToValidUTF8(string(body), "\uFFFD")
		e.Attempts = append(e.Attempts, a)
	}
	return e, rows.Err()
}

func (s *Store) RawBody(ctx context.Context, id int64) ([]byte, error) {
	var b []byte
	err := s.db.QueryRowContext(ctx, `SELECT raw_body FROM events WHERE id = ?`, id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return b, err
}

// trimPartialRune drops a multi-byte character cut in half at the end of b.
func trimPartialRune(b []byte) []byte {
	for i := 1; i < utf8.UTFMax && i <= len(b); i++ {
		if c := b[len(b)-i]; utf8.RuneStart(c) {
			if !utf8.FullRune(b[len(b)-i:]) {
				return b[:len(b)-i]
			}
			break
		}
	}
	return b
}
