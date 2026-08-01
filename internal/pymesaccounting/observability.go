package pymesaccounting

import (
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
)

type metricKey struct {
	method string
	route  string
	status int
}

type metricValue struct {
	count           uint64
	durationSeconds float64
}

type HTTPMetrics struct {
	mu      sync.RWMutex
	values  map[metricKey]metricValue
	started time.Time
}

func NewHTTPMetrics() *HTTPMetrics {
	return &HTTPMetrics{values: make(map[metricKey]metricValue), started: time.Now().UTC()}
}

func (m *HTTPMetrics) Observe(method, route string, status int, duration time.Duration) {
	if m == nil {
		return
	}
	key := metricKey{method: method, route: route, status: status}
	m.mu.Lock()
	value := m.values[key]
	value.count++
	value.durationSeconds += duration.Seconds()
	m.values[key] = value
	m.mu.Unlock()
}

func (m *HTTPMetrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintln(w, "# HELP pymes_accounting_http_requests_total HTTP requests handled by the private accounting boundary.")
	_, _ = fmt.Fprintln(w, "# TYPE pymes_accounting_http_requests_total counter")
	_, _ = fmt.Fprintln(w, "# HELP pymes_accounting_http_request_duration_seconds_total Total request duration by route and status.")
	_, _ = fmt.Fprintln(w, "# TYPE pymes_accounting_http_request_duration_seconds_total counter")
	_, _ = fmt.Fprintln(w, "# HELP pymes_accounting_process_uptime_seconds Process uptime in seconds.")
	_, _ = fmt.Fprintln(w, "# TYPE pymes_accounting_process_uptime_seconds gauge")

	m.mu.RLock()
	keys := make([]metricKey, 0, len(m.values))
	for key := range m.values {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].route != keys[j].route {
			return keys[i].route < keys[j].route
		}
		if keys[i].method != keys[j].method {
			return keys[i].method < keys[j].method
		}
		return keys[i].status < keys[j].status
	})
	for _, key := range keys {
		value := m.values[key]
		labels := fmt.Sprintf(
			`method=%q,route=%q,status=%q`,
			key.method, key.route, strconv.Itoa(key.status),
		)
		_, _ = fmt.Fprintf(
			w, "pymes_accounting_http_requests_total{%s} %d\n",
			labels, value.count,
		)
		_, _ = fmt.Fprintf(
			w, "pymes_accounting_http_request_duration_seconds_total{%s} %.9f\n",
			labels, value.durationSeconds,
		)
	}
	m.mu.RUnlock()
	_, _ = fmt.Fprintf(
		w, "pymes_accounting_process_uptime_seconds %.3f\n",
		time.Since(m.started).Seconds(),
	)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(value []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(value)
}

func observeHTTP(next http.Handler, metrics *HTTPMetrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)
		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		duration := time.Since(started)
		metrics.Observe(r.Method, route, status, duration)

		spanContext := trace.SpanContextFromContext(r.Context())
		traceID := ""
		if spanContext.IsValid() {
			traceID = spanContext.TraceID().String()
		}
		// Deliberately omit URL, query, organization ID, request/response body,
		// credentials and free-form accounting text.
		slog.InfoContext(
			r.Context(),
			"accounting_http_request",
			"method", r.Method,
			"route", route,
			"status", status,
			"duration_ms", duration.Milliseconds(),
			"request_id", safeLogIdentifier(r.Header.Get("X-Request-ID")),
			"correlation_id", safeLogIdentifier(r.Header.Get("X-Correlation-ID")),
			"trace_id", traceID,
		)
	})
}

func instrumentHTTP(handler http.Handler, metrics *HTTPMetrics) http.Handler {
	return otelhttp.NewHandler(
		observeHTTP(handler, metrics),
		"pymes-accounting",
		otelhttp.WithMessageEvents(otelhttp.ReadEvents, otelhttp.WriteEvents),
	)
}

func safeLogIdentifier(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 128 {
		return "redacted"
	}
	for _, character := range value {
		isLower := character >= 'a' && character <= 'z'
		isUpper := character >= 'A' && character <= 'Z'
		isDigit := character >= '0' && character <= '9'
		isSeparator := character == '-' || character == '_' || character == '.'
		if !isLower && !isUpper && !isDigit && !isSeparator {
			return "redacted"
		}
	}
	return value
}
