package inbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"
)

const (
	pollInterval    = time.Second
	deliveryTimeout = 30 * time.Second
	maxResponseBody = 64 << 10
)

// DefaultRetryDelays are the waits before each automatic retry: long enough in
// total to outlast a restart or a deploy of the target.
var DefaultRetryDelays = []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute}

// Worker delivers queued attempts one at a time, oldest first.
type Worker struct {
	store       *Store
	client      *http.Client
	retryDelays []time.Duration
	wake        chan struct{}
}

func NewWorker(store *Store, retryDelays []time.Duration) *Worker {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableCompression = true // don't add an Accept-Encoding the sender never sent
	return &Worker{
		store:       store,
		retryDelays: retryDelays,
		client: &http.Client{
			Transport: t,
			Timeout:   deliveryTimeout,
			// Following a 301/302 would turn the POST into a GET without a body.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		wake: make(chan struct{}, 1),
	}
}

// Wake makes the worker check the queue now instead of at the next poll.
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run processes the queue until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		w.drain(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-w.wake:
		}
	}
}

func (w *Worker) drain(ctx context.Context) {
	for ctx.Err() == nil {
		job, err := w.store.ClaimNext(ctx)
		if errors.Is(err, ErrNotFound) {
			return
		}
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("claim delivery", "err", err)
			}
			return
		}
		res := w.deliver(ctx, job)
		if ctx.Err() != nil && res.Err != nil {
			return // interrupted by shutdown: stays in_progress, requeued at startup
		}
		// The delivery happened, so record it even if shutdown has begun.
		if err := w.store.Finish(context.WithoutCancel(ctx), job, res, w.retryDelays); err != nil {
			slog.Error("save delivery result", "attempt", job.AttemptID, "err", err)
			return
		}
		slog.Info("delivery finished", "event", job.EventID, "attempt", job.AttemptID, "trigger", job.Trigger, "status", res.Status, "err", res.Err)
	}
}

func (w *Worker) deliver(ctx context.Context, j Job) Result {
	res := Result{TargetURL: j.TargetURL}
	u, err := url.Parse(j.TargetURL)
	if err != nil {
		res.Err = err
		return res
	}
	if j.RawQuery != "" {
		if u.RawQuery != "" {
			u.RawQuery += "&"
		}
		u.RawQuery += j.RawQuery
	}
	res.TargetURL = u.String()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, res.TargetURL, bytes.NewReader(j.RawBody))
	if err != nil {
		res.Err = err
		return res
	}
	req.Header = forwardHeaders(j.Header)

	resp, err := w.client.Do(req)
	if err != nil {
		res.Err = err
		return res
	}
	defer resp.Body.Close()
	res.Status = resp.StatusCode
	res.ResponseBody, res.Err = io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	return res
}
