package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/api"
	"github.com/fluxpipe/fluxpipe/internal/config"
	"github.com/fluxpipe/fluxpipe/internal/scheduler"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/fluxpipe/fluxpipe/internal/telemetry"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	shutdownTrace, err := telemetry.Init(ctx)
	if err != nil {
		logger.Error("trace init", "error", err)
		os.Exit(1)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	repo, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Error("open metadata store", "error", err)
		os.Exit(1)
	}
	defer repo.Close()
	if os.Getenv("FLUXPIPE_SCHEDULER") == "kubernetes" {
		controller, err := scheduler.New(repo, logger)
		if err != nil {
			logger.Error("scheduler init", "error", err)
			os.Exit(1)
		}
		go controller.Run(ctx)
	}

	srv := &http.Server{Addr: cfg.APIAddr, Handler: telemetry.HTTP(api.New(repo, logger)), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("FluxPipe API listening", "addr", cfg.APIAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("API server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("API shutdown failed", "error", err)
	}
}
