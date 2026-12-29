// Command api runs the TaskGrid HTTP API.
//
// Usage:
//
//	api              serve requests
//	api migrate      apply database migrations and exit
//	api healthcheck  exit 0 if the local server is ready (used by Docker)
package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Josepha3/TaskGrid/internal/api"
	"github.com/Josepha3/TaskGrid/internal/config"
	"github.com/Josepha3/TaskGrid/internal/logging"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/migrations"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "taskgrid:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := logging.New(os.Stdout, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	switch command {
	case "":
		return serve(ctx, stop, cfg, log)
	case "migrate":
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		applied, err := storage.Migrate(ctx, cfg.DatabaseURL, migrations.FS)
		if err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		log.Info("migrations complete", "applied", applied)
		return nil
	case "healthcheck":
		return healthcheck(ctx, cfg)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func serve(ctx context.Context, stop context.CancelFunc, cfg config.Config, log *slog.Logger) error {
	store, err := storage.Open(ctx, cfg.DatabaseURL, storage.Options{
		MaxConns:         cfg.DBMaxConns,
		ConnectTimeout:   cfg.DBConnectTimeout,
		StatementTimeout: cfg.RequestTimeout,
	}, migrations.FS)
	if err != nil {
		return err
	}
	defer store.Close()

	// Redis is only health-checked in Phase 1; nothing depends on it.
	redis.SetLogger(redisLogger{log}) // keep all output structured
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		DialTimeout:  cfg.ReadinessTimeout,
		ReadTimeout:  cfg.ReadinessTimeout,
		WriteTimeout: cfg.ReadinessTimeout,
		MaxRetries:   -1,
	})
	defer func() { _ = rdb.Close() }()

	var dashboard fs.FS
	if cfg.DashboardDir != "" {
		if _, err := os.Stat(filepath.Join(cfg.DashboardDir, "index.html")); err != nil {
			return fmt.Errorf("DASHBOARD_DIR: %w", err)
		}
		dashboard = os.DirFS(cfg.DashboardDir)
	}

	srv := &http.Server{
		Handler: api.New(api.Options{
			Store:            store,
			RedisPing:        func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
			Logger:           log,
			MaxBodyBytes:     cfg.MaxBodyBytes,
			RequestTimeout:   cfg.RequestTimeout,
			ReadinessTimeout: cfg.ReadinessTimeout,
			MaxQueueDepth:    cfg.MaxQueueDepth,
			SubmitRate:       cfg.SubmitRate,
			SubmitBurst:      cfg.SubmitBurst,
			APIToken:         cfg.APIToken,
			DemoEnabled:      cfg.DemoEnabled,
			Dashboard:        dashboard,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.RequestTimeout + 5*time.Second,
		WriteTimeout:      cfg.RequestTimeout + 10*time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Info("api listening", "addr", ln.Addr().String())

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	stop() // a second signal now kills the process immediately

	log.Info("shutting down", "timeout", cfg.ShutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	log.Info("stopped")
	return nil
}

// redisLogger sends go-redis internal messages through slog.
type redisLogger struct{ log *slog.Logger }

func (r redisLogger) Printf(ctx context.Context, format string, v ...any) {
	r.log.DebugContext(ctx, "redis client", "detail", fmt.Sprintf(format, v...))
}

func healthcheck(ctx context.Context, cfg config.Config) error {
	host, port, err := net.SplitHostPort(cfg.HTTPAddr)
	if err != nil {
		return err
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.ReadinessTimeout+time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/health/ready", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", resp.Status)
	}
	return nil
}
