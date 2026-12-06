package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go-stream-kubernetes/internal/analytics"
	"go-stream-kubernetes/internal/store"
	"go-stream-kubernetes/internal/telemetry"
)

func newApp(t *testing.T, mini *miniredis.Miniredis) *Server {
	t.Helper()
	repository := store.New(redis.NewClient(&redis.Options{Addr: mini.Addr(), MaxRetries: -1}), 30*time.Second, 1000)
	app := New(repository, telemetry.New(32), slog.New(slog.NewJSONHandler(io.Discard, nil)), 4, 32, time.Second)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Error(err)
		}
		_ = repository.Close()
	})
	return app
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}
func input(cpu, rps float64) string {
	return fmt.Sprintf(`{"device_id":"sensor","timestamp":"2025-01-01T00:00:00Z","cpu":%g,"rps":%g}`, cpu, rps)
}

func TestTwoReplicasIngestAndCacheConsistency(t *testing.T) {
	mini := miniredis.RunT(t)
	apps := []http.Handler{newApp(t, mini).Handler(), newApp(t, mini).Handler()}
	for i := 0; i < 50; i++ {
		w := request(apps[i%2], "POST", "/metrics", input(39+2*float64(i%2), 390+20*float64(i%2)))
		if w.Code != 201 {
			t.Fatalf("ingest %d: %d %s", i, w.Code, w.Body.String())
		}
		var answer IngestResult
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatal(err)
		}
		if answer.Revision != int64(i+1) || answer.Assessment.PreviousCount != i || !answer.Assessment.Warmup {
			t.Fatalf("warmup: %+v", answer)
		}
	}
	w := request(apps[0], "POST", "/metrics", input(90, 900))
	var assessment IngestResult
	if err := json.Unmarshal(w.Body.Bytes(), &assessment); err != nil {
		t.Fatal(err)
	}
	if w.Code != 201 || assessment.Revision != 51 || assessment.Assessment.Warmup || !assessment.Assessment.Anomaly.Any {
		t.Fatalf("anomaly: %+v", assessment)
	}
	bypass := request(apps[0], "GET", "/analyze?device_id=sensor&cache=0", "")
	miss := request(apps[0], "GET", "/analyze?device_id=sensor&cache=1", "")
	hit := request(apps[1], "GET", "/analyze?device_id=sensor", "")
	if bypass.Code != 200 || miss.Code != 200 || hit.Code != 200 || bypass.Header().Get("X-Cache") != "bypass" || miss.Header().Get("X-Cache") != "miss" || hit.Header().Get("X-Cache") != "hit" {
		t.Fatal("cache modes not reflected")
	}
	if !bytes.Equal(bypass.Body.Bytes(), miss.Body.Bytes()) || !bytes.Equal(miss.Body.Bytes(), hit.Body.Bytes()) {
		t.Fatal("cache changed analysis output")
	}
	request(apps[1], "POST", "/metrics", input(40, 400))
	fresh := request(apps[0], "GET", "/analyze?device_id=sensor", "")
	var summary AnalyzeResult
	if err := json.Unmarshal(fresh.Body.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if fresh.Header().Get("X-Cache") != "miss" || summary.Revision != 52 || summary.Count != 50 || !summary.Ready {
		t.Fatalf("stale analysis: %+v", summary)
	}
	metrics := request(apps[0], "GET", "/metrics", "")
	if metrics.Code != 200 || !strings.Contains(metrics.Body.String(), `stream_anomalies_total{metric="any"} 1`) {
		t.Fatal("anomaly metrics missing")
	}
}

func TestHTTPValidationAndRouting(t *testing.T) {
	mini := miniredis.RunT(t)
	h := newApp(t, mini).Handler()
	for _, body := range []string{`{`, `null`, `{"timestamp":"bad","cpu":40,"rps":400}`, `{"timestamp":"2025-01-01T00:00:00Z","cpu":40}`, `{"timestamp":"2025-01-01T00:00:00Z","cpu":null,"rps":400}`, input(-1, 400), input(101, 400), input(40, -1), input(40, 400) + `{}`, strings.Replace(input(40, 400), `"sensor"`, `"bad{}"`, 1), strings.Replace(input(40, 400), `"rps":400`, `"rps":400,"extra":true`, 1)} {
		if w := request(h, "POST", "/metrics", body); w.Code != 400 {
			t.Errorf("invalid body accepted: %d %s", w.Code, body)
		}
	}
	if w := request(h, "POST", "/metrics", `{"device_id":"`+strings.Repeat("x", 20<<10)+`"}`); w.Code != 413 {
		t.Fatal("large body not rejected", w.Code)
	}
	if w := request(h, "GET", "/analyze?cache=yes", ""); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := request(h, "GET", "/analyze?device_id=unknown", ""); w.Code != 404 {
		t.Fatal(w.Code)
	}
	if w := request(h, "PUT", "/metrics", ""); w.Code != 405 {
		t.Fatal(w.Code)
	}
	if w := request(h, "GET", "/health/ready", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := request(h, "GET", "/debug/pprof/", ""); w.Code != 404 {
		t.Fatal("pprof exposed on public port")
	}
}

type blockingRepo struct {
	entered chan struct{}
	release chan struct{}
}

func (r *blockingRepo) Ping(context.Context) error { return nil }
func (r *blockingRepo) Append(ctx context.Context, e analytics.Event) (store.Snapshot, error) {
	r.entered <- struct{}{}
	select {
	case <-r.release:
		return store.Snapshot{Revision: 1}, nil
	case <-ctx.Done():
		return store.Snapshot{}, ctx.Err()
	}
}
func (r *blockingRepo) Snapshot(context.Context, string, bool) (store.Snapshot, error) {
	return store.Snapshot{}, nil
}
func (r *blockingRepo) Cache(context.Context, string, int64, []byte) (bool, error) { return false, nil }

func TestBoundedQueueAndCompletedWorkResponse(t *testing.T) {
	repo := &blockingRepo{entered: make(chan struct{}, 4), release: make(chan struct{})}
	app := New(repo, telemetry.New(1), slog.New(slog.NewJSONHandler(io.Discard, nil)), 1, 1, time.Second)
	h := app.Handler()
	first := make(chan int, 1)
	second := make(chan int, 1)
	go func() { first <- request(h, "POST", "/metrics", input(40, 400)).Code }()
	select {
	case <-repo.entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	select {
	case <-first:
		t.Fatal("HTTP responded before completed processing")
	default:
	}
	go func() { second <- request(h, "POST", "/metrics", input(40, 400)).Code }()
	deadline := time.Now().Add(time.Second)
	for len(app.queue) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("queue was not filled")
		}
		time.Sleep(time.Millisecond)
	}
	if w := request(h, "POST", "/metrics", input(40, 400)); w.Code != 503 {
		t.Fatal("full queue did not reject", w.Code)
	}
	close(repo.release)
	for _, done := range []chan int{first, second} {
		select {
		case code := <-done:
			if code != 201 {
				t.Fatal(code)
			}
		case <-time.After(time.Second):
			t.Fatal("worker did not finish")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := app.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if w := request(h, "POST", "/metrics", input(40, 400)); w.Code != 503 {
		t.Fatal("shutdown accepted event")
	}
}
