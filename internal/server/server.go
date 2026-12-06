package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go-stream-kubernetes/internal/analytics"
	"go-stream-kubernetes/internal/store"
	"go-stream-kubernetes/internal/telemetry"
)

var ErrQueueFull = errors.New("ingest queue is full")

type Repository interface {
	Ping(context.Context) error
	Append(context.Context, analytics.Event) (store.Snapshot, error)
	Snapshot(context.Context, string, bool) (store.Snapshot, error)
	Cache(context.Context, string, int64, []byte) (bool, error)
}

type IngestResult struct {
	DeviceID   string               `json:"device_id"`
	Revision   int64                `json:"revision"`
	Assessment analytics.Assessment `json:"assessment"`
}

type AnalyzeResult struct {
	DeviceID string `json:"device_id"`
	Revision int64  `json:"revision"`
	analytics.Summary
	ForecastNext analytics.Values `json:"forecast_next"`
}

type job struct {
	ctx   context.Context
	event analytics.Event
	reply chan result
}
type result struct {
	value IngestResult
	err   error
}
type Server struct {
	repo         Repository
	metrics      *telemetry.Metrics
	logger       *slog.Logger
	queue        chan job
	workers      sync.WaitGroup
	mu           sync.RWMutex
	closed       bool
	done         chan struct{}
	stopping     atomic.Bool
	redisTimeout time.Duration
}

func New(repo Repository, m *telemetry.Metrics, logger *slog.Logger, workers, capacity int, redisTimeout time.Duration) *Server {
	s := &Server{repo: repo, metrics: m, logger: logger, queue: make(chan job, capacity), done: make(chan struct{}), redisTimeout: redisTimeout}
	for i := 0; i < workers; i++ {
		s.workers.Add(1)
		go s.worker()
	}
	go func() { s.workers.Wait(); close(s.done) }()
	return s
}

func (s *Server) worker() {
	defer s.workers.Done()
	for task := range s.queue {
		s.metrics.Queue.Dec()
		s.process(task)
	}
}
func (s *Server) process(task job) {
	start := time.Now()
	defer func() {
		s.metrics.Processing.Observe(time.Since(start).Seconds())
		if value := recover(); value != nil {
			s.metrics.Events.WithLabelValues("failed").Inc()
			s.logger.Error("worker panic recovered", "panic", value)
			task.reply <- result{err: errors.New("internal processing error")}
		}
	}()
	ctx, cancel := context.WithTimeout(task.ctx, s.redisTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		s.metrics.Events.WithLabelValues("failed").Inc()
		task.reply <- result{err: err}
		return
	}
	snapshot, err := s.repo.Append(ctx, task.event)
	if err != nil {
		s.metrics.Events.WithLabelValues("failed").Inc()
		task.reply <- result{err: err}
		return
	}
	assessment := analytics.Assess(snapshot.Window, task.event)
	s.metrics.Events.WithLabelValues("processed").Inc()
	s.metrics.Window.Observe(float64(assessment.PreviousCount))
	if assessment.Warmup {
		s.metrics.Warmup.Inc()
	}
	if assessment.Anomaly.CPU {
		s.metrics.Anomalies.WithLabelValues("cpu").Inc()
	}
	if assessment.Anomaly.RPS {
		s.metrics.Anomalies.WithLabelValues("rps").Inc()
	}
	if assessment.Anomaly.Any {
		s.metrics.Anomalies.WithLabelValues("any").Inc()
	}
	task.reply <- result{value: IngestResult{DeviceID: task.event.DeviceID, Revision: snapshot.Revision, Assessment: assessment}}
}

func (s *Server) submit(ctx context.Context, event analytics.Event) (IngestResult, error) {
	task := job{ctx: ctx, event: event, reply: make(chan result, 1)}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return IngestResult{}, ErrQueueFull
	}
	s.metrics.Queue.Inc()
	select {
	case s.queue <- task:
		s.mu.RUnlock()
	default:
		s.metrics.Queue.Dec()
		s.mu.RUnlock()
		return IngestResult{}, ErrQueueFull
	}
	select {
	case answer := <-task.reply:
		return answer.value, answer.err
	case <-ctx.Done():
		return IngestResult{}, ctx.Err()
	}
}

func (s *Server) StopAccepting() { s.stopping.Store(true) }
func (s *Server) Close(ctx context.Context) error {
	s.StopAccepting()
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.queue)
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		http.Error(w, "JSON encoding failed", http.StatusInternalServerError)
		return
	}
	writeBytes(w, status, data)
}
func writeBytes(w http.ResponseWriter, status int, data []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	if s.stopping.Load() {
		writeError(w, 503, "service is stopping")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	var input struct {
		DeviceID  string     `json:"device_id"`
		Timestamp *time.Time `json:"timestamp"`
		CPU       *float64   `json:"cpu"`
		RPS       *float64   `json:"rps"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeError(w, 413, "body exceeds 16 KiB")
		} else {
			writeError(w, 400, "invalid JSON or timestamp")
		}
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		writeError(w, 400, "body must contain one JSON object")
		return
	}
	if input.Timestamp == nil || input.CPU == nil || input.RPS == nil {
		writeError(w, 400, "timestamp, cpu and rps are required")
		return
	}
	device, err := analytics.DeviceID(input.DeviceID)
	if err != nil {
		writeError(w, 400, err.Error())
		return
	}
	event := analytics.Event{DeviceID: device, Timestamp: input.Timestamp.UTC(), CPU: *input.CPU, RPS: *input.RPS}
	if err = event.Validate(); err != nil {
		writeError(w, 400, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	answer, err := s.submit(ctx, event)
	if err != nil {
		switch {
		case errors.Is(err, ErrQueueFull), errors.Is(err, store.ErrDeviceLimit):
			w.Header().Set("Retry-After", "1")
			writeError(w, 503, err.Error())
		case errors.Is(err, context.DeadlineExceeded):
			writeError(w, 504, "processing deadline exceeded")
		case errors.Is(err, context.Canceled):
			writeError(w, 408, "request canceled")
		default:
			writeError(w, 503, "storage or processing unavailable")
		}
		return
	}
	writeJSON(w, http.StatusCreated, answer)
}

func (s *Server) analyze(w http.ResponseWriter, r *http.Request) {
	device, err := analytics.DeviceID(r.URL.Query().Get("device_id"))
	if err != nil {
		writeError(w, 400, err.Error())
		return
	}
	mode := r.URL.Query().Get("cache")
	if mode != "" && mode != "0" && mode != "1" {
		writeError(w, 400, "cache must be 0 or 1")
		return
	}
	useCache := mode != "0"
	ctx, cancel := context.WithTimeout(r.Context(), s.redisTimeout)
	defer cancel()
	snapshot, err := s.repo.Snapshot(ctx, device, useCache)
	if err != nil {
		s.metrics.Cache.WithLabelValues("error").Inc()
		writeError(w, 503, "storage unavailable")
		return
	}
	if snapshot.Revision == 0 {
		writeError(w, 404, "device has no accepted events")
		return
	}
	if len(snapshot.Cached) > 0 {
		s.metrics.Cache.WithLabelValues("hit").Inc()
		w.Header().Set("X-Cache", "hit")
		writeBytes(w, 200, snapshot.Cached)
		return
	}
	cacheState := "bypass"
	if useCache {
		cacheState = "miss"
	}
	s.metrics.Cache.WithLabelValues(cacheState).Inc()
	w.Header().Set("X-Cache", cacheState)
	summary := analytics.Summarize(snapshot.Window)
	answer := AnalyzeResult{DeviceID: device, Revision: snapshot.Revision, Summary: summary, ForecastNext: summary.Mean}
	data, err := json.Marshal(answer)
	if err != nil {
		writeError(w, 500, "analysis encoding failed")
		return
	}
	if useCache {
		if _, err = s.repo.Cache(ctx, device, snapshot.Revision, data); err != nil {
			s.logger.Warn("derived cache write failed", "error", err)
		}
	}
	writeBytes(w, 200, data)
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /metrics", s.ingest)
	mux.Handle("GET /metrics", s.metrics.Handler())
	mux.HandleFunc("GET /analyze", s.analyze)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		if s.stopping.Load() {
			writeError(w, 503, "service is stopping")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := s.repo.Ping(ctx); err != nil {
			writeError(w, 503, "Redis unavailable")
			return
		}
		writeJSON(w, 200, map[string]string{"status": "ready"})
	})
	recoverer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if value := recover(); value != nil {
				s.logger.Error("HTTP panic recovered", "error", fmt.Sprint(value))
				writeError(w, 500, "internal server error")
			}
		}()
		mux.ServeHTTP(w, r)
	})
	return s.metrics.Middleware(recoverer)
}
