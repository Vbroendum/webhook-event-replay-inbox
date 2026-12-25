package inbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	w := NewWorker(e.store)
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
