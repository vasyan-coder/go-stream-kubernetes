package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"go-stream-kubernetes/internal/server"
	"go-stream-kubernetes/internal/store"
	"go-stream-kubernetes/internal/telemetry"
)

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

type config struct {
	httpAddr, pprofAddr, redisAddr, password string
	workers, capacity, maxDevices            int
	ttl, timeout                             time.Duration
}

func loadConfig() (config, error) {
	c := config{httpAddr: env("HTTP_ADDR", ":8080"), pprofAddr: env("PPROF_ADDR", ":6060"), redisAddr: env("REDIS_ADDR", "localhost:6379"), password: os.Getenv("REDIS_PASSWORD")}
	if env("WINDOW_SIZE", "50") != "50" {
		return c, errors.New("WINDOW_SIZE is fixed at 50")
	}
	for _, v := range []struct {
		key, fallback string
		target        *int
		max           int
	}{{"WORKERS", "4", &c.workers, 64}, {"QUEUE_CAPACITY", "2048", &c.capacity, 65536}, {"MAX_DEVICES", "1000", &c.maxDevices, 10000}} {
		n, err := strconv.Atoi(env(v.key, v.fallback))
		if err != nil || n < 1 || n > v.max {
			return c, fmt.Errorf("invalid %s", v.key)
		}
		*v.target = n
	}
	var err error
	c.ttl, err = time.ParseDuration(env("CACHE_TTL", "30s"))
	if err != nil || c.ttl < time.Millisecond || c.ttl > time.Hour {
		return c, errors.New("CACHE_TTL must be between 1ms and 1h")
	}
	c.timeout, err = time.ParseDuration(env("REDIS_TIMEOUT", "2s"))
	if err != nil || c.timeout < time.Millisecond || c.timeout > 5*time.Second {
		return c, errors.New("REDIS_TIMEOUT must be between 1ms and 5s")
	}
	if c.httpAddr == "" || c.redisAddr == "" || c.pprofAddr == "" {
		return c, errors.New("server addresses cannot be empty")
	}
	return c, nil
}

func run(logger *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	// Disabling automatic retries avoids replaying a committed ingest script
	// after an ambiguous network failure. Clients should inspect timeout outcomes.
	client := redis.NewClient(&redis.Options{Addr: cfg.redisAddr, Password: cfg.password, PoolSize: 32, MinIdleConns: 4, MaxRetries: -1, DialTimeout: cfg.timeout, ReadTimeout: cfg.timeout, WriteTimeout: cfg.timeout, ContextTimeoutEnabled: true})
	repository := store.New(client, cfg.ttl, cfg.maxDevices)
	defer repository.Close()
	m := telemetry.New(cfg.capacity)
	app := server.New(repository, m, logger, cfg.workers, cfg.capacity, cfg.timeout)
	public := &http.Server{Addr: cfg.httpAddr, Handler: app.Handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 7 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	profMux := http.NewServeMux()
	profMux.HandleFunc("GET /debug/pprof/", pprof.Index)
	profMux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	profMux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	profMux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	profMux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	prof := &http.Server{Addr: cfg.pprofAddr, Handler: profMux, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errorsCh := make(chan error, 2)
	go func() { errorsCh <- public.ListenAndServe() }()
	go func() { errorsCh <- prof.ListenAndServe() }()
	logger.Info("service listening", "http", cfg.httpAddr, "pprof", cfg.pprofAddr, "workers", cfg.workers, "window", 50, "max_devices", cfg.maxDevices, "cache_ttl", cfg.ttl.String())
	select {
	case <-ctx.Done():
	case err = <-errorsCh:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	app.StopAccepting()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := public.Shutdown(shutdown); e != nil {
		logger.Error("HTTP shutdown", "error", e)
		_ = public.Close()
	}
	if e := prof.Shutdown(shutdown); e != nil {
		_ = prof.Close()
	}
	drain, stopDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopDrain()
	if e := app.Close(drain); e != nil {
		logger.Error("worker shutdown", "error", e)
	}
	return err
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("service failed", "error", err)
		os.Exit(1)
	}
}
