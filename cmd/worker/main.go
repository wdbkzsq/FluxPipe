package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/fluxpipe/fluxpipe/internal/config"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/fluxpipe/fluxpipe/internal/worker"
	_ "github.com/go-sql-driver/mysql"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	repo, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Error("open metadata store", "error", err)
		os.Exit(1)
	}
	defer repo.Close()

	sinkDB, err := sql.Open("mysql", cfg.MySQLDSN)
	if err != nil {
		logger.Error("open MySQL sink", "error", err)
		os.Exit(1)
	}
	defer sinkDB.Close()
	if err := sinkDB.PingContext(ctx); err != nil {
		logger.Error("connect to MySQL sink", "error", err)
		os.Exit(1)
	}

	retries, _ := strconv.Atoi(os.Getenv("MAX_RETRIES"))
	if retries < 1 {
		retries = 5
	}
	w := worker.Worker{
		Repo: repo, Sink: worker.MySQLSink{DB: sinkDB}, Brokers: cfg.KafkaBrokers,
		TaskID: os.Getenv("FLUXPIPE_TASK_ID"), MaxRetries: retries, Logger: logger,
	}
	if w.TaskID == "" {
		logger.Error("FLUXPIPE_TASK_ID is required")
		os.Exit(2)
	}
	if err := w.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}
