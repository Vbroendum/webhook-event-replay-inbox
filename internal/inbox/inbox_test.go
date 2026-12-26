package inbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

type received struct {
	header http.Header
	query  string
	body   []byte
}

type env struct {
	store         *Store
	ingest, admin *httptest.Server
	got           chan received
}

func setup(t *testing.T) *env {
	t.Helper()
	e := &env{got: make(chan received, 10)}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		e.got <- received{r.Header, r.URL.RawQuery, b}
	}))
	t.Cleanup(target.Close)

	var err error
	if e.store, err = OpenStore(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.store.Close() })
	if err := e.store.PutSource(t.Context(), "github", target.URL); err != nil {
		t.Fatal(err)
	}
	w := NewWorker(e.store, DefaultRetryDelays)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	s := NewServer(e.store, w.Wake)
	e.ingest, e.admin = httptest.NewServer(s.Ingest()), httptest.NewServer(s.Admin())
	t.Cleanup(e.ingest.Close)
	t.Cleanup(e.admin.Close)
	return e
}

func (e *env) next(t *testing.T) received {
	t.Helper()
	select {
	case r := <-e.got:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery")
		return received{}
	}
}

func post(t *testing.T, url string, body []byte, h http.Header, want int) {
	t.Helper()
	req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
	if h != nil {
		req.Header = h
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("POST %s: got %d, want %d", url, resp.StatusCode, want)
	}
}

func sign(b []byte) string {
	m := hmac.New(sha256.New, []byte("secret"))
	m.Write(b)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

func TestIngestAndReplayKeepSignatureValid(t *testing.T) {
	e := setup(t)
	// Odd whitespace, duplicate keys, invalid UTF-8 and NUL must all survive.
	body := []byte("{ \"b\":1,\r\n\t\"a\" : 1.0, \"a\":2, \"x\":\"\xff\x00\" }\n")
	h := http.Header{
		"X-Hub-Signature-256": {sign(body)},
		"X-Multi":             {"one", "two"},
		"Connection":          {"X-Hop"},
		"X-Hop":               {"drop me"},
		"Keep-Alive":          {"timeout=5"},
	}
	post(t, e.ingest.URL+"/in/github?a=1&b=%20", body, h, 200)
	first := e.next(t)
	post(t, e.admin.URL+"/events/1/replay", nil, nil, 202)
	second := e.next(t)

	for name, r := range map[string]received{"ingest": first, "replay": second} {
		if !bytes.Equal(r.body, body) {
			t.Errorf("%s: body changed: %q", name, r.body)
		}
		if r.header.Get("X-Hub-Signature-256") != sign(r.body) {
			t.Errorf("%s: signature does not verify", name)
		}
		if got := r.header.Values("X-Multi"); len(got) != 2 {
			t.Errorf("%s: X-Multi = %q", name, got)
		}
		if r.query != "a=1&b=%20" {
			t.Errorf("%s: query = %q", name, r.query)
		}
		for _, k := range []string{"Connection", "Keep-Alive", "X-Hop"} {
			if r.header.Get(k) != "" {
				t.Errorf("%s: hop-by-hop header %s was forwarded", name, k)
			}
		}
	}
}

func TestEmptyBody(t *testing.T) {
	e := setup(t)
	post(t, e.ingest.URL+"/in/github", nil, nil, 200)
	if r := e.next(t); len(r.body) != 0 {
		t.Errorf("body = %q", r.body)
	}
}

func TestRejects(t *testing.T) {
	e := setup(t)
	post(t, e.ingest.URL+"/in/nope", nil, nil, 404)
	post(t, e.ingest.URL+"/in/github", bytes.Repeat([]byte("x"), maxBody+1), nil, 413)
	post(t, e.ingest.URL+"/events/1/replay", nil, nil, 404) // not on the public port
	post(t, e.admin.URL+"/events/99/replay", nil, nil, 404)
	post(t, e.admin.URL+"/events/1/replay", nil, http.Header{"Sec-Fetch-Site": {"cross-site"}}, 403)
}

func TestInterruptedDeliveryIsRequeued(t *testing.T) {
	ctx := t.Context()
	s, err := OpenStore(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.PutSource(ctx, "x", "http://example.invalid")
	if _, err := s.SaveEvent(ctx, Event{SourceID: "x", Header: http.Header{}, RawBody: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	a, err := s.ClaimNext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimNext(ctx); err != ErrNotFound {
		t.Fatalf("attempt claimed twice: %v", err)
	}
	if err := s.RequeueInterrupted(ctx); err != nil {
		t.Fatal(err)
	}
	if b, err := s.ClaimNext(ctx); err != nil || a.AttemptID != b.AttemptID {
		t.Fatalf("not requeued: %v", err)
	}
}

func TestForwardHeadersLeavesInputAlone(t *testing.T) {
	in := http.Header{"Connection": {"close, X-A"}, "X-A": {"1"}, "Te": {"trailers"}, "Content-Length": {"3"}, "X-B": {"2"}}
	out := forwardHeaders(in)
	if len(in) != 5 {
		t.Error("input was modified")
	}
	if len(out) != 2 || out.Get("X-B") != "2" || strings.Join(out["User-Agent"], "") != "" {
		t.Errorf("out = %v", out)
	}
}

// retryStore returns a store holding one event whose first delivery is claimed.
func retryStore(t *testing.T) (*Store, Job) {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.PutSource(t.Context(), "x", "http://example.invalid"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveEvent(t.Context(), Event{SourceID: "x", Header: http.Header{}, RawBody: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	return s, claim(t, s)
}

func claim(t *testing.T, s *Store) Job {
	t.Helper()
	j, err := s.ClaimNext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func finish(t *testing.T, s *Store, j Job, r Result, delays ...time.Duration) {
	t.Helper()
	if err := s.Finish(t.Context(), j, r, delays); err != nil {
		t.Fatal(err)
	}
}

func wantIdle(t *testing.T, s *Store) {
	t.Helper()
	if j, err := s.ClaimNext(t.Context()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected nothing due, got %+v, %v", j, err)
	}
}

func pending(t *testing.T, s *Store) (n int) {
	t.Helper()
	if err := s.db.QueryRow(`SELECT count(*) FROM delivery_attempts WHERE state = 'pending'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRetriesStopAfterLimit(t *testing.T) {
	s, j := retryStore(t)
	fail := Result{Status: 503}
	finish(t, s, j, fail, 0, 0, 0)
	for range 3 {
		if j = claim(t, s); j.Trigger != "retry" {
			t.Fatalf("trigger = %q", j.Trigger)
		}
		finish(t, s, j, fail, 0, 0, 0)
	}
	wantIdle(t, s)

	// A manual replay gets exactly one attempt.
	if _, err := s.QueueReplay(t.Context(), j.EventID); err != nil {
		t.Fatal(err)
	}
	finish(t, s, claim(t, s), fail, 0, 0, 0)
	if n := pending(t, s); n != 0 {
		t.Fatalf("%d pending after failed replay", n)
	}
}

func TestRetryWaitsAndReplayReplacesIt(t *testing.T) {
	s, j := retryStore(t)
	finish(t, s, j, Result{Err: errors.New("refused")}, time.Hour)
	if n := pending(t, s); n != 1 {
		t.Fatalf("%d pending, want 1", n)
	}
	wantIdle(t, s) // queued, but not due
	if _, err := s.QueueReplay(t.Context(), j.EventID); err != nil {
		t.Fatal(err)
	}
	if j := claim(t, s); j.Trigger != "replay" {
		t.Fatalf("trigger = %q", j.Trigger)
	}
	if n := pending(t, s); n != 0 {
		t.Fatalf("%d pending, want the retry removed", n)
	}
}

func TestReplayDuringDeliverySuppressesRetry(t *testing.T) {
	s, j := retryStore(t)
	if _, err := s.QueueReplay(t.Context(), j.EventID); err != nil {
		t.Fatal(err)
	}
	finish(t, s, j, Result{Status: 500}, 0)
	if n := pending(t, s); n != 1 {
		t.Fatalf("%d pending, want only the replay", n)
	}
}

func TestOnlyTemporaryFailuresAreRetried(t *testing.T) {
	for status, want := range map[int]int{200: 0, 302: 0, 400: 0, 401: 0, 404: 0, 408: 1, 429: 1, 500: 1, 503: 1} {
		s, j := retryStore(t)
		finish(t, s, j, Result{Status: status}, time.Hour)
		if n := pending(t, s); n != want {
			t.Errorf("status %d: %d retries queued, want %d", status, n, want)
		}
	}
}

func getJSON(t *testing.T, url string, want int, v any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("GET %s: got %d, want %d", url, resp.StatusCode, want)
	}
	if v != nil {
		if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
			t.Fatal(err)
		}
	}
}

func TestListEvents(t *testing.T) {
	e := setup(t)
	if err := e.store.PutSource(t.Context(), "other", "http://example.invalid"); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{"github", "other", "github", "github"} {
		if _, err := e.store.SaveEvent(t.Context(), Event{SourceID: src, Header: http.Header{}, RawBody: []byte("abc")}); err != nil {
			t.Fatal(err)
		}
	}
	for query, want := range map[string]struct {
		ids  []int64
		more bool
	}{
		"":                           {[]int64{4, 3, 2, 1}, false},
		"?limit=2":                   {[]int64{4, 3}, true},
		"?limit=2&before=3":          {[]int64{2, 1}, false},
		"?source_id=github&before=4": {[]int64{3, 1}, false},
		"?source_id=github&limit=2":  {[]int64{4, 3}, true},
		"?source_id=missing":         {nil, false},
	} {
		var got struct {
			Events  []EventSummary `json:"events"`
			HasMore bool           `json:"has_more"`
		}
		getJSON(t, e.admin.URL+"/events"+query, 200, &got)
		var ids []int64
		for _, ev := range got.Events {
			ids = append(ids, ev.ID)
			if ev.BodySize != 3 {
				t.Errorf("body_size = %d", ev.BodySize)
			}
		}
		if !slices.Equal(ids, want.ids) || got.HasMore != want.more {
			t.Errorf("%q: got %v more=%v, want %v", query, ids, got.HasMore, want)
		}
	}
	for _, bad := range []string{"?limit=0", "?limit=201", "?before=x"} {
		getJSON(t, e.admin.URL+"/events"+bad, 400, nil)
	}
	getJSON(t, e.ingest.URL+"/events", 404, nil) // not on the public port
}

func TestEventDetailAndRawBody(t *testing.T) {
	s, j := retryStore(t)
	finish(t, s, j, Result{Status: 503, ResponseBody: []byte("down\xff")}, time.Hour)
	binary := []byte("<script>\xff\x00")
	if _, err := s.SaveEvent(t.Context(), Event{SourceID: "x", Header: http.Header{"X-A": {"1", "2"}}, RawBody: binary}); err != nil {
		t.Fatal(err)
	}
	admin := httptest.NewServer(NewServer(s, func() {}).Admin())
	defer admin.Close()

	var d EventDetail
	getJSON(t, admin.URL+"/events/1", 200, &d)
	if d.Status != "pending" || d.Trigger != "retry" || len(d.Attempts) != 2 {
		t.Fatalf("detail = %+v", d)
	}
	if a := d.Attempts[1]; a.State != "failed" || *a.ResponseStatus != 503 || a.ResponseBody != "down\uFFFD" {
		t.Errorf("first attempt = %+v", a)
	}
	if d.Body == nil || *d.Body != "a" {
		t.Errorf("body = %v", d.Body)
	}

	d = EventDetail{}
	getJSON(t, admin.URL+"/events/2", 200, &d)
	if d.Body != nil || len(d.Headers["X-A"]) != 2 {
		t.Errorf("binary event = %+v", d)
	}
	getJSON(t, admin.URL+"/events/99", 404, nil)

	resp, err := http.Get(admin.URL + "/events/2/body")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	if !bytes.Equal(got, binary) {
		t.Errorf("raw body = %q", got)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/octet-stream" ||
		!strings.HasPrefix(resp.Header.Get("Content-Disposition"), "attachment") {
		t.Errorf("payload may be rendered inline: %q", ct)
	}
}

func TestLongBodyPreviewKeepsWholeCharacters(t *testing.T) {
	s, _ := retryStore(t)
	body := []byte("a" + strings.Repeat("\u00e6", maxPreview)) // cut falls mid-character
	id, err := s.SaveEvent(t.Context(), Event{SourceID: "x", Header: http.Header{}, RawBody: body})
	if err != nil {
		t.Fatal(err)
	}
	d, err := s.Event(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if !d.BodyTruncated || d.Body == nil || len(*d.Body) != maxPreview-1 {
		t.Errorf("truncated=%v body nil=%v", d.BodyTruncated, d.Body == nil)
	}
}
