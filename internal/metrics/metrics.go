// Package metrics defines all Prometheus metrics for the KV store.
//
// # Design
//
// All metrics live in a single custom Registry (not the global default).
// This avoids polluting the global namespace and makes testing cleaner —
// each test can create its own registry without interference.
//
// # Metric naming conventions (Prometheus standard)
//
//   - kvstore_ prefix on everything
//   - _total suffix on counters
//   - _seconds suffix on durations
//   - _bytes suffix on sizes
//   - Labels use snake_case
//
// # What we instrument
//
//   - RPC layer: request latency histogram + request counter per method/status
//   - Replication: replication latency + failure counter
//   - Gossip: alive/suspect/dead member gauges
//   - Store: key count gauge, WAL write counter
//   - Node: uptime counter (useful for detecting restarts in Grafana)
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds all instrumentation for one KV store node.
type Metrics struct {
	Registry *prometheus.Registry

	// ── RPC layer ─────────────────────────────────────────────────────────────

	// RequestDuration tracks how long each RPC takes.
	// Labels: method (e.g. "Put"), status ("ok" or "error")
	// Type: Histogram — lets us compute p50/p95/p99 latency in Grafana.
	// Why histogram over summary? Histograms are aggregatable across nodes;
	// summaries are computed client-side and can't be summed across replicas.
	RequestDuration *prometheus.HistogramVec

	// RequestsTotal counts completed RPCs.
	// Labels: method, status
	RequestsTotal *prometheus.CounterVec

	// ── Replication ───────────────────────────────────────────────────────────

	// ReplicationDuration tracks how long fan-out replication takes per key.
	ReplicationDuration prometheus.Histogram

	// ReplicationFailures counts replication errors per peer.
	// Label: peer (address of the failing replica)
	ReplicationFailures *prometheus.CounterVec

	// ── Gossip / membership ───────────────────────────────────────────────────

	// MembersAlive is the number of nodes currently considered alive.
	MembersAlive prometheus.Gauge
	// MembersSuspect is the number of nodes in the suspect state.
	MembersSuspect prometheus.Gauge
	// MembersDead is the number of nodes declared dead (not yet removed).
	MembersDead prometheus.Gauge

	// ── Storage ───────────────────────────────────────────────────────────────

	// KeysTotal is the current number of keys in the local store.
	// Type: Gauge — it goes up and down as keys are added and expire.
	KeysTotal prometheus.Gauge

	// WALWritesTotal counts WAL append operations (Put + Delete).
	WALWritesTotal prometheus.Counter

	// ── Node ──────────────────────────────────────────────────────────────────

	// NodeInfo exposes static node metadata as labels on a gauge with value 1.
	// Pattern borrowed from kube-state-metrics — lets you join metadata to
	// other metrics in Grafana using label_replace().
	NodeInfo *prometheus.GaugeVec
}

// New creates and registers all metrics into a fresh Registry.
// Call Handler() on the returned Metrics to get the /metrics HTTP handler.
func New(nodeID, addr string) *Metrics {
	reg := prometheus.NewRegistry()

	// Go runtime metrics (goroutine count, GC stats, memory) — free and useful.
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{
		Registry: reg,

		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "kvstore_request_duration_seconds",
			Help: "gRPC request latency by method and status.",
			// Buckets cover 100µs to 10s — appropriate for a networked KV store.
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 10},
		}, []string{"method", "status"}),

		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kvstore_requests_total",
			Help: "Total number of gRPC requests by method and status.",
		}, []string{"method", "status"}),

		ReplicationDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "kvstore_replication_duration_seconds",
			Help:    "Time to fan out a write to all replicas.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5},
		}),

		ReplicationFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kvstore_replication_failures_total",
			Help: "Number of failed replication RPCs per peer.",
		}, []string{"peer"}),

		MembersAlive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kvstore_members_alive",
			Help: "Number of cluster members currently considered alive.",
		}),
		MembersSuspect: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kvstore_members_suspect",
			Help: "Number of cluster members in the suspect state.",
		}),
		MembersDead: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kvstore_members_dead",
			Help: "Number of cluster members declared dead.",
		}),

		KeysTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kvstore_keys_total",
			Help: "Current number of keys in the local store.",
		}),

		WALWritesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "kvstore_wal_writes_total",
			Help: "Total number of WAL append operations (puts + deletes).",
		}),

		NodeInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "kvstore_node_info",
			Help: "Static node metadata. Value is always 1; use labels for joins.",
		}, []string{"node_id", "addr"}),
	}

	reg.MustRegister(
		m.RequestDuration,
		m.RequestsTotal,
		m.ReplicationDuration,
		m.ReplicationFailures,
		m.MembersAlive,
		m.MembersSuspect,
		m.MembersDead,
		m.KeysTotal,
		m.WALWritesTotal,
		m.NodeInfo,
	)

	// Emit node metadata as a constant gauge.
	m.NodeInfo.WithLabelValues(nodeID, addr).Set(1)

	return m
}

// Handler returns the HTTP handler that serves /metrics.
// Mount this at /metrics in your metrics HTTP server.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true, // emit OpenMetrics format when requested
	})
}
