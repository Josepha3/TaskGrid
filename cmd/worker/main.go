// Command worker executes queued jobs.
//
// Usage:
//
//	worker              process jobs until SIGINT or SIGTERM
//	worker healthcheck  exit 0 if the database is reachable and migrated
package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Josepha3/TaskGrid/internal/config"
	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/logging"
	"github.com/Josepha3/TaskGrid/internal/metrics"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/internal/worker"
	"github.com/Josepha3/TaskGrid/migrations"
)

const statementTimeout = 5 * time.Second

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "taskgrid worker:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.LoadWorker(os.Getenv)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := storage.Open(ctx, cfg.DatabaseURL, storage.Options{
		MaxConns:         cfg.DBMaxConns,
		ConnectTimeout:   cfg.DBConnectTimeout,
		StatementTimeout: statementTimeout,
	}, migrations.FS)
	if err != nil {
		return err
	}

	if len(args) > 0 {
		defer store.Close()
		if args[0] != "healthcheck" {
			return fmt.Errorf("unknown command %q", args[0])
		}
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return store.Ready(ctx)
	}

	log := logging.New(os.Stdout, cfg.LogLevel)
	registry := handlers.Builtin(cfg.MaxSleep)
	id := workerID()
	var registryM metrics.Registry
	workerMetrics := worker.NewMetrics(&registryM)
	if cfg.MetricsAddr != "" {
		ln, err := net.Listen("tcp", cfg.MetricsAddr)
		if err != nil {
			return fmt.Errorf("metrics listen: %w", err)
		}
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", registryM.Handler(nil))
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		defer func() { _ = srv.Close() }()
	}
	engine := worker.New(store, registry, log, worker.Options{
		ID:              id,
		Metrics:         workerMetrics,
		Concurrency:     cfg.Concurrency,
		PollInterval:    cfg.PollInterval,
		JobTimeout:      cfg.JobTimeout,
		ShutdownGrace:   cfg.ShutdownTimeout,
		FinalizeTimeout: 5 * time.Second,
		DBTimeout:       statementTimeout + cfg.DBConnectTimeout + time.Second,
		// Renewal and recovery share the pool with the slots.
		MaxBackoff:    15 * time.Second,
		RetryBase:     cfg.RetryBaseDelay,
		RetryMax:      cfg.RetryMaxDelay,
		Lease:         cfg.Lease,
		FairnessEvery: cfg.FairnessEvery,
	})
	log.Info("worker started", "worker_id", id, "concurrency", cfg.Concurrency, "job_types", registry.Types())
	context.AfterFunc(ctx, stop) // a second signal kills the process

	if err := engine.Run(ctx); err != nil {
		// Do not wait for the pool: a stuck handler's process is about to exit.
		return err
	}
	store.Close()
	log.Info("worker stopped", "worker_id", id)
	return nil
}

// workerID is unique per process: the host name alone repeats across restarts.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), strings.ToLower(rand.Text()[:8]))
}
