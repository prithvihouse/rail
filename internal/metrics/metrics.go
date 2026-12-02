// Package metrics exposes broker and storage events as Prometheus metrics.
// It implements broker.Hooks, so neither storage nor broker imports
// Prometheus.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds every Rail metric in its own registry.
type Metrics struct {
	reg *prometheus.Registry

	published, storageErrors, truncations   *prometheus.CounterVec
	delivered, acked, redelivered, dlq      *prometheus.CounterVec
	checkpointErrors                        *prometheus.CounterVec
	depth                                   *prometheus.GaugeVec
	publishLatency, fsyncDuration, batchLen *prometheus.HistogramVec
}

// New registers all metrics.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	f := factory{reg}
	m := &Metrics{
		reg:              reg,
		published:        f.counter("published_total", "Messages durably published.", "topic"),
		delivered:        f.counter("delivered_total", "Messages delivered to consumers, including redeliveries.", "topic", "group"),
		acked:            f.counter("acked_total", "Messages acked.", "topic", "group"),
		redelivered:      f.counter("redelivered_total", "Messages delivered again after a lease expired or a nack.", "topic", "group"),
		dlq:              f.counter("dlq_total", "Messages moved to a dead-letter topic.", "topic", "group"),
		storageErrors:    f.counter("storage_errors_total", "Write or fsync failures that put a log into the failed state.", "topic"),
		checkpointErrors: f.counter("checkpoint_errors_total", "Failed checkpoint writes (retried on the next tick).", "topic", "group"),
		truncations:      f.counter("recovery_truncations_total", "Torn final records truncated during startup recovery.", "topic"),
		depth:            f.gauge("group_depth", "Durable messages not yet done (acked or dead-lettered) by the group.", "topic", "group"),
		publishLatency: f.histogram("publish_latency_seconds", "Publish latency inside the broker, including fsync wait.",
			prometheus.ExponentialBuckets(0.00005, 2, 18), "topic"),
		fsyncDuration: f.histogram("fsync_duration_seconds", "Duration of each log fsync.",
			prometheus.ExponentialBuckets(0.00005, 2, 18), "topic"),
		batchLen: f.histogram("group_commit_batch_size", "Records made durable by one fsync.",
			prometheus.ExponentialBuckets(1, 2, 12), "topic"),
	}
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Handler serves /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// Registry is exposed for tests.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

func (m *Metrics) Published(topic string, d time.Duration) {
	m.published.WithLabelValues(topic).Inc()
	m.publishLatency.WithLabelValues(topic).Observe(d.Seconds())
}
func (m *Metrics) Delivered(topic, group string, n int) {
	m.delivered.WithLabelValues(topic, group).Add(float64(n))
}
func (m *Metrics) Redelivered(topic, group string, n int) {
	m.redelivered.WithLabelValues(topic, group).Add(float64(n))
}
func (m *Metrics) Acked(topic, group string, n int) {
	m.acked.WithLabelValues(topic, group).Add(float64(n))
}
func (m *Metrics) DeadLettered(topic, group string) { m.dlq.WithLabelValues(topic, group).Inc() }
func (m *Metrics) CheckpointError(topic, group string) {
	m.checkpointErrors.WithLabelValues(topic, group).Inc()
}
func (m *Metrics) GroupDepth(topic, group string, depth uint64) {
	m.depth.WithLabelValues(topic, group).Set(float64(depth))
}
func (m *Metrics) StorageError(topic string)       { m.storageErrors.WithLabelValues(topic).Inc() }
func (m *Metrics) RecoveryTruncation(topic string) { m.truncations.WithLabelValues(topic).Inc() }
func (m *Metrics) FsyncDuration(topic string, d time.Duration) {
	m.fsyncDuration.WithLabelValues(topic).Observe(d.Seconds())
}
func (m *Metrics) BatchSize(topic string, n int) {
	m.batchLen.WithLabelValues(topic).Observe(float64(n))
}

type factory struct{ reg *prometheus.Registry }

const namespace = "rail"

func (f factory) counter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}, labels)
	f.reg.MustRegister(c)
	return c
}

func (f factory) gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help}, labels)
	f.reg.MustRegister(g)
	return g
}

func (f factory) histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: name, Help: help, Buckets: buckets}, labels)
	f.reg.MustRegister(h)
	return h
}
