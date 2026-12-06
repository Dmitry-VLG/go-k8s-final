package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"example.com/go-k8s-final/internal/analytics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

type metric struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}
type analysis struct {
	Metric metric           `json:"metric"`
	CPU    analytics.Result `json:"cpu"`
	RPS    analytics.Result `json:"rps"`
}
type engine struct {
	events          chan metric
	mu              sync.RWMutex
	latest          analysis
	processed       uint64
	cache           *redis.Client
	cacheQueue      chan analysis
	registry        *prometheus.Registry
	requests        *prometheus.CounterVec
	latency         *prometheus.HistogramVec
	anomalies       *prometheus.CounterVec
	cacheErrors     prometheus.Counter
	processedEvents prometheus.Counter
}

func newEngine(size int) *engine {
	e := &engine{events: make(chan metric, size), cacheQueue: make(chan analysis, 1), registry: prometheus.NewRegistry()}
	e.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "service_http_requests_total", Help: "HTTP requests by route and status."}, []string{"route", "status"})
	e.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "service_http_request_duration_seconds", Help: "HTTP request duration in seconds.", Buckets: prometheus.DefBuckets}, []string{"route"})
	e.anomalies = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "service_anomalies_total", Help: "Detected anomalous observations."}, []string{"signal"})
	e.anomalies.WithLabelValues("cpu")
	e.anomalies.WithLabelValues("rps")
	e.cacheErrors = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_cache_errors_total", Help: "Redis cache operation failures."})
	e.processedEvents = prometheus.NewCounter(prometheus.CounterOpts{Name: "service_events_processed_total", Help: "Events processed by analytics."})
	e.registry.MustRegister(e.requests, e.latency, e.anomalies, e.cacheErrors, e.processedEvents)
	return e
}
func (e *engine) run(ctx context.Context) {
	cpu, rps := analytics.NewWindow(50), analytics.NewWindow(50)
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-e.events:
			a := analysis{Metric: m, CPU: cpu.Observe(m.CPU), RPS: rps.Observe(m.RPS)}
			if a.CPU.Anomaly {
				e.anomalies.WithLabelValues("cpu").Inc()
			}
			if a.RPS.Anomaly {
				e.anomalies.WithLabelValues("rps").Inc()
			}
			e.mu.Lock()
			e.latest = a
			e.processed++
			e.mu.Unlock()
			e.processedEvents.Inc()
			if e.cache != nil {
				select {
				case e.cacheQueue <- a:
				default:
				}
			}
		}
	}
}

// cacheWriter keeps Redis I/O off the analysis path; queued writes may be skipped.
func (e *engine) cacheWriter(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case a := <-e.cacheQueue:
			data, err := json.Marshal(a)
			if err != nil {
				e.cacheErrors.Inc()
				continue
			}
			writeCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			err = e.cache.Set(writeCtx, "go-service:latest", data, time.Minute).Err()
			cancel()
			if err != nil {
				e.cacheErrors.Inc()
			}
		}
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int)        { s.status = code; s.ResponseWriter.WriteHeader(code) }
func (s *statusWriter) Write(b []byte) (int, error) { return s.ResponseWriter.Write(b) }

func (e *engine) instrument(route string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next(sw, r)
		e.requests.WithLabelValues(route, http.StatusText(sw.status)).Inc()
		e.latency.WithLabelValues(route).Observe(time.Since(start).Seconds())
	}
}
func (e *engine) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ingest", e.instrument("ingest", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var m metric
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		d.DisallowUnknownFields()
		if err := d.Decode(&m); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		if m.Timestamp.IsZero() || math.IsNaN(m.CPU) || math.IsInf(m.CPU, 0) || m.CPU < 0 || m.CPU > 100 || math.IsNaN(m.RPS) || math.IsInf(m.RPS, 0) || m.RPS < 0 {
			http.Error(w, "timestamp required; cpu must be 0..100 and rps >= 0", http.StatusBadRequest)
			return
		}
		select {
		case e.events <- m:
			w.WriteHeader(http.StatusAccepted)
		default:
			http.Error(w, "analytics queue is full", http.StatusServiceUnavailable)
		}
	}))
	mux.HandleFunc("GET /analyze", e.instrument("analyze", func(w http.ResponseWriter, r *http.Request) {
		if e.cache != nil {
			readCtx, cancel := context.WithTimeout(r.Context(), 200*time.Millisecond)
			data, err := e.cache.Get(readCtx, "go-service:latest").Bytes()
			cancel()
			if err == nil && json.Valid(data) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Data-Source", "redis")
				_, _ = w.Write(data)
				return
			}
			if err != nil && !errors.Is(err, redis.Nil) {
				e.cacheErrors.Inc()
			}
		}
		e.mu.RLock()
		latest, n := e.latest, e.processed
		e.mu.RUnlock()
		if n == 0 {
			http.Error(w, "no samples processed", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Data-Source", "memory")
		if err := json.NewEncoder(w).Encode(latest); err != nil {
			log.Printf("encode response: %v", err)
		}
	}))
	mux.Handle("GET /metrics", promhttp.HandlerFor(e.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}
func main() {
	addr := flag.String("listen", ":8080", "HTTP listen address")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	e := newEngine(4096)
	if address := os.Getenv("REDIS_ADDR"); address != "" {
		e.cache = redis.NewClient(&redis.Options{Addr: address, Password: os.Getenv("REDIS_PASSWORD"), DialTimeout: 200 * time.Millisecond, ReadTimeout: 200 * time.Millisecond, WriteTimeout: 200 * time.Millisecond, MaxRetries: 0})
		defer e.cache.Close()
		go e.cacheWriter(ctx)
	}
	go e.run(ctx)
	srv := &http.Server{Addr: *addr, Handler: e.routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Printf("listening on %s", *addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
