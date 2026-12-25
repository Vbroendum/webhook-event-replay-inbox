package main

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Vbroendum/webhook-event-replay-inbox/internal/inbox"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ingestAddr := cmp.Or(os.Getenv("INGEST_ADDR"), "127.0.0.1:8080")
	adminAddr := cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:8081")
	dbPath := cmp.Or(os.Getenv("DB_PATH"), "data/inbox.db")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return err
	}
	store, err := inbox.OpenStore(dbPath)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.RequeueInterrupted(ctx); err != nil {
		return err
	}

	worker := inbox.NewWorker(store)
	srv := inbox.NewServer(store, worker.Wake)
	servers := []*http.Server{
		{Addr: ingestAddr, Handler: srv.Ingest()},
		{Addr: adminAddr, Handler: srv.Admin()},
	}

	errs := make(chan error, len(servers))
	for _, s := range servers {
		s.ReadHeaderTimeout = 10 * time.Second
		s.ReadTimeout = 60 * time.Second
		go func() {
			if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				errs <- err
			}
		}()
	}
	var wg sync.WaitGroup
	wg.Go(func() { worker.Run(ctx) })
	slog.Info("listening", "ingest", ingestAddr, "admin", adminAddr, "db", dbPath)

	select {
	case <-ctx.Done():
	case err = <-errs:
		stop()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		s.Shutdown(shutdownCtx)
	}
	wg.Wait()
	return err
}
