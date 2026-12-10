/*
Copyright 2026 The KEDA Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package adapter

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	DefaultPromMetricsNamespace = "keda"

	StatusSuccess             = "success"
	StatusInvalidSelector     = "invalid_selector"
	StatusMissingScaledObject = "missing_scaled_object"
	StatusGRPCNotReady        = "grpc_not_ready"
	StatusGRPCError           = "grpc_error"
)

var (
	externalMetricRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: DefaultPromMetricsNamespace,
			Subsystem: "metrics_adapter",
			Name:      "requests_total",
			Help:      "Total number of external metric requests handled by the KEDA Metrics Server",
		},
		[]string{"namespace", "status"},
	)
	externalMetricRequestDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: DefaultPromMetricsNamespace,
			Subsystem: "metrics_adapter",
			Name:      "request_duration_seconds",
			Help:      "Duration in seconds of external metric requests handled by the KEDA Metrics Server",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		},
		[]string{"namespace", "status"},
	)
)

func init() {
	metrics.Registry.MustRegister(externalMetricRequestsTotal)
	metrics.Registry.MustRegister(externalMetricRequestDurationSeconds)
}

// RecordExternalMetricRequest records the outcome and latency of an HPA external metric request.
func RecordExternalMetricRequest(namespace, status string, duration time.Duration) {
	labels := prometheus.Labels{
		"namespace": namespace,
		"status":    status,
	}
	externalMetricRequestsTotal.With(labels).Inc()
	externalMetricRequestDurationSeconds.With(labels).Observe(duration.Seconds())
}
