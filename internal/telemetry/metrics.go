package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry      *prometheus.Registry
	Requests      *prometheus.CounterVec
	Latency       *prometheus.HistogramVec
	Events        *prometheus.CounterVec
	Anomalies     *prometheus.CounterVec
	Warmup        prometheus.Counter
	Queue         prometheus.Gauge
	QueueCapacity prometheus.Gauge
	Cache         *prometheus.CounterVec
	Processing    prometheus.Histogram
	Window        prometheus.Histogram
}

func New(capacity int) *Metrics {
	buckets := []float64{.0001, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5}
	m := &Metrics{
		Registry:      prometheus.NewRegistry(),
		Requests:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_http_requests_total", Help: "Completed requests, including errors and rejected requests."}, []string{"method", "route", "status"}),
		Latency:       prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "stream_http_request_duration_seconds", Help: "End-to-end handler latency including queue and processing.", Buckets: buckets}, []string{"method", "route"}),
		Events:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_events_total", Help: "Events completed or failed by workers."}, []string{"outcome"}),
		Anomalies:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_anomalies_total", Help: "Events exceeding two population standard deviations after warmup."}, []string{"metric"}),
		Warmup:        prometheus.NewCounter(prometheus.CounterOpts{Name: "stream_warmup_events_total", Help: "Events assessed with fewer than 50 previous samples."}),
		Queue:         prometheus.NewGauge(prometheus.GaugeOpts{Name: "stream_queue_depth", Help: "Requests currently waiting in the bounded ingest queue."}),
		QueueCapacity: prometheus.NewGauge(prometheus.GaugeOpts{Name: "stream_queue_capacity", Help: "Maximum requests waiting in the ingest queue."}),
		Cache:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stream_cache_requests_total", Help: "Derived analysis cache request outcomes."}, []string{"result"}),
		Processing:    prometheus.NewHistogram(prometheus.HistogramOpts{Name: "stream_processing_duration_seconds", Help: "Redis append and previous-window analytics duration.", Buckets: buckets}),
		Window:        prometheus.NewHistogram(prometheus.HistogramOpts{Name: "stream_window_samples", Help: "Reference-window length used for ingest decisions.", Buckets: []float64{0, 10, 20, 30, 40, 49, 50}}),
	}
	m.Registry.MustRegister(m.Requests, m.Latency, m.Events, m.Anomalies, m.Warmup, m.Queue, m.QueueCapacity, m.Cache, m.Processing, m.Window, prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	m.QueueCapacity.Set(float64(capacity))
	for _, v := range []string{"cpu", "rps", "any"} {
		m.Anomalies.WithLabelValues(v).Add(0)
	}
	for _, v := range []string{"processed", "failed"} {
		m.Events.WithLabelValues(v).Add(0)
	}
	for _, v := range []string{"hit", "miss", "bypass", "error"} {
		m.Cache.WithLabelValues(v).Add(0)
	}
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (w *recorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
		w.ResponseWriter.WriteHeader(code)
	}
}
func (w *recorder) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}
func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (m *Metrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health/live" || r.URL.Path == "/health/ready" || (r.URL.Path == "/metrics" && r.Method == http.MethodGet) {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		route := "unmatched"
		if r.URL.Path == "/metrics" || r.URL.Path == "/analyze" {
			route = r.URL.Path
		}
		method := r.Method
		switch method {
		case "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS":
		default:
			method = "OTHER"
		}
		wrapped := &recorder{ResponseWriter: w}
		next.ServeHTTP(wrapped, r)
		status := wrapped.status
		if status == 0 {
			status = 200
		}
		m.Requests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
		m.Latency.WithLabelValues(method, route).Observe(time.Since(start).Seconds())
	})
}
