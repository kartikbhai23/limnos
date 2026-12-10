package main

// Prometheus metrics in the text exposition format on their own port (METRICS_ADDR), written by
// hand so the gateway needs no metrics library: Flight SQL calls by method and status, refusals,
// and how long queries wait for a slot.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Upper bounds, in seconds, of the queue-wait histogram's buckets.
var waitBuckets = []float64{0.005, 0.05, 0.25, 1, 5, 15, 30}

// Refusal reasons, by the status code the gateway refuses a call with.
var refusalReasons = map[codes.Code]string{
	codes.ResourceExhausted: "busy",            // waited QUEUE_TIMEOUT for a query slot
	codes.PermissionDenied:  "denied",          // a statement outside the caller's grants
	codes.Unauthenticated:   "unauthenticated", // a missing or unknown token
}

type metrics struct {
	mu      sync.Mutex
	calls   map[[2]string]uint64 // {method, status code}
	refused map[string]uint64
	waits   []uint64 // per bucket of waitBuckets, then +Inf; not cumulative
	waitSum float64
	waiting int
}

func newMetrics() *metrics {
	m := &metrics{calls: map[[2]string]uint64{}, refused: map[string]uint64{}, waits: make([]uint64, len(waitBuckets)+1)}
	for _, r := range refusalReasons {
		m.refused[r] = 0 // listed from the start, so alerts on them see a zero rather than nothing
	}
	return m
}

var stats = newMetrics()

func (m *metrics) call(method string, err error) {
	code := status.Code(err)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[[2]string{path.Base(method), code.String()}]++
	if r, ok := refusalReasons[code]; ok {
		m.refused[r]++
	}
}

// queued counts a query that starts (+1) or stops (-1) waiting for a slot.
func (m *metrics) queued(n int) {
	m.mu.Lock()
	m.waiting += n
	m.mu.Unlock()
}

func (m *metrics) waited(d time.Duration) {
	s := d.Seconds()
	i := sort.SearchFloat64s(waitBuckets, s) // the first bucket with s <= its bound
	m.mu.Lock()
	m.waits[i]++
	m.waitSum += s
	m.mu.Unlock()
}

// middleware counts every call's outcome. It goes first, so it also sees calls the token check refuses.
func (m *metrics) middleware() flight.ServerMiddleware {
	return flight.ServerMiddleware{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			resp, err := h(ctx, req)
			m.call(info.FullMethod, err)
			return resp, err
		},
		Stream: func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			err := h(srv, ss)
			m.call(info.FullMethod, err)
			return err
		},
	}
}

func (m *metrics) write(w io.Writer, p *pool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprint(w, "# HELP limnos_gateway_calls_total Flight SQL calls by method and gRPC status code.\n"+
		"# TYPE limnos_gateway_calls_total counter\n")
	keys := make([][2]string, 0, len(m.calls))
	for k := range m.calls {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+" "+keys[i][1] < keys[j][0]+" "+keys[j][1] })
	for _, k := range keys {
		fmt.Fprintf(w, "limnos_gateway_calls_total{method=%q,code=%q} %d\n", k[0], k[1], m.calls[k])
	}

	fmt.Fprint(w, "# HELP limnos_gateway_refusals_total Calls refused: busy (no query slot in time), denied (no grant), unauthenticated.\n"+
		"# TYPE limnos_gateway_refusals_total counter\n")
	reasons := make([]string, 0, len(m.refused))
	for r := range m.refused {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		fmt.Fprintf(w, "limnos_gateway_refusals_total{reason=%q} %d\n", r, m.refused[r])
	}

	fmt.Fprint(w, "# HELP limnos_gateway_queue_wait_seconds Time queries waited for a query slot, including those refused as busy.\n"+
		"# TYPE limnos_gateway_queue_wait_seconds histogram\n")
	var n uint64
	for i, le := range waitBuckets {
		n += m.waits[i]
		fmt.Fprintf(w, "limnos_gateway_queue_wait_seconds_bucket{le=\"%g\"} %d\n", le, n)
	}
	n += m.waits[len(waitBuckets)]
	fmt.Fprintf(w, "limnos_gateway_queue_wait_seconds_bucket{le=\"+Inf\"} %d\n", n)
	fmt.Fprintf(w, "limnos_gateway_queue_wait_seconds_sum %g\nlimnos_gateway_queue_wait_seconds_count %d\n", m.waitSum, n)

	fmt.Fprintf(w, "# HELP limnos_gateway_queries_waiting Queries waiting for a query slot now.\n"+
		"# TYPE limnos_gateway_queries_waiting gauge\nlimnos_gateway_queries_waiting %d\n", m.waiting)
	total, free := p.counts()
	fmt.Fprintf(w, "# HELP limnos_gateway_query_slots Query slots on Quack servers in rotation (MAX_CONCURRENT_QUERIES each) and how many are free now.\n"+
		"# TYPE limnos_gateway_query_slots gauge\n"+
		"limnos_gateway_query_slots{state=\"total\"} %d\nlimnos_gateway_query_slots{state=\"free\"} %d\n", total, free)
	fmt.Fprint(w, "# HELP limnos_gateway_quack_up Whether each Quack server is in rotation (1) or can't be reached (0).\n"+
		"# TYPE limnos_gateway_quack_up gauge\n")
	for _, srv := range p.status() {
		up := 0
		if srv["up"].(bool) {
			up = 1
		}
		fmt.Fprintf(w, "limnos_gateway_quack_up{server=%q} %d\n", srv["uri"], up)
	}
	fmt.Fprint(w, "# HELP limnos_gateway_models_pinned dbt models pinned to each Quack server now (see pin.go).\n"+
		"# TYPE limnos_gateway_models_pinned gauge\n")
	for _, srv := range p.status() {
		fmt.Fprintf(w, "limnos_gateway_models_pinned{server=%q} %d\n", srv["uri"], srv["pinned"])
	}
	fmt.Fprint(w, "# HELP limnos_gateway_models_total dbt models pinned to each Quack server since the gateway started.\n"+
		"# TYPE limnos_gateway_models_total counter\n")
	for _, srv := range p.status() {
		fmt.Fprintf(w, "limnos_gateway_models_total{server=%q} %d\n", srv["uri"], srv["models"])
	}
}

// serveMetrics serves /metrics and /ready on addr until the process exits.
func serveMetrics(addr string, p *pool) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		stats.write(w, p)
	})
	// For readiness probes: 503 while the Quack server can't be reached, so clients go to other gateways.
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !p.ready() {
			http.Error(w, "the Quack server can't be reached", http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return srv.ListenAndServe()
}
