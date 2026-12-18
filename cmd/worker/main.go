package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/fluxpipe/fluxpipe/internal/config"
	"github.com/fluxpipe/fluxpipe/internal/store"
	"github.com/fluxpipe/fluxpipe/internal/telemetry"
	"github.com/fluxpipe/fluxpipe/internal/worker"
	_ "github.com/go-sql-driver/mysql"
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
	sink := worker.MySQLSink{DB: sinkDB, TaskID: os.Getenv("FLUXPIPE_TASK_ID")}
	if err := sink.Ensure(ctx); err != nil {
		logger.Error("initialize sink metadata", "error", err)
		os.Exit(1)
	}
	metrics := &worker.Metrics{}
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	metricsServer := &http.Server{Addr: ":9090", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server", "error", err)
		}
	}()
	defer metricsServer.Close()
	var sourceDB *sql.DB
	if dsn := os.Getenv("SOURCE_MYSQL_DSN"); dsn != "" {
		sourceDB, err = sql.Open("mysql", dsn)
		if err != nil {
			logger.Error("open source", "error", err)
			os.Exit(1)
		}
		defer sourceDB.Close()
	}
	w := worker.Worker{
		Repo: repo, Sink: sink, Brokers: cfg.KafkaBrokers, Metrics: metrics, SourceDB: sourceDB,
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
