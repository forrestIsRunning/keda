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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

func TestRecordExternalMetricRequest(t *testing.T) {
	externalMetricRequestsTotal.Reset()
	externalMetricRequestDurationSeconds.Reset()

	RecordExternalMetricRequest("prod", StatusSuccess, 25*time.Millisecond)
	RecordExternalMetricRequest("prod", StatusSuccess, 75*time.Millisecond)
	RecordExternalMetricRequest("prod", StatusGRPCError, 150*time.Millisecond)

	assert.Equal(t, float64(2), testutil.ToFloat64(externalMetricRequestsTotal.WithLabelValues("prod", StatusSuccess)))
	assert.Equal(t, float64(1), testutil.ToFloat64(externalMetricRequestsTotal.WithLabelValues("prod", StatusGRPCError)))

	mfs, err := metrics.Registry.Gather()
	require.NoError(t, err)

	var foundHistogram bool
	for _, mf := range mfs {
		if mf.GetName() == "keda_metrics_adapter_request_duration_seconds" {
			foundHistogram = true
			for _, m := range mf.GetMetric() {
				var status string
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "status" {
						status = lp.GetValue()
					}
				}
				if status == StatusSuccess {
					assert.Equal(t, uint64(2), m.GetHistogram().GetSampleCount())
					assert.InDelta(t, 0.1, m.GetHistogram().GetSampleSum(), 1e-6)
				}
			}
		}
	}
	assert.True(t, foundHistogram, "expected keda_metrics_adapter_request_duration_seconds histogram to be registered")
}
