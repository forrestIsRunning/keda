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

package provider

import (
	"context"
	"errors"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/metrics/pkg/apis/external_metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	cmprovider "sigs.k8s.io/custom-metrics-apiserver/pkg/provider"

	kedav1alpha1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	adaptermetrics "github.com/kedacore/keda/v2/pkg/metricscollector/adapter"
)

type fakeMetricsClient struct {
	ready bool
	url   string
	resp  *external_metrics.ExternalMetricValueList
	err   error
}

func (f *fakeMetricsClient) WaitForConnectionReady(_ context.Context, _ logr.Logger) bool {
	return f.ready
}

func (f *fakeMetricsClient) GetServerURL() string {
	return f.url
}

func (f *fakeMetricsClient) GetMetrics(_ context.Context, _, _, _ string) (*external_metrics.ExternalMetricValueList, error) {
	return f.resp, f.err
}

func gatherAdapterRequestCount(t *testing.T, namespace, status string) float64 {
	t.Helper()
	mfs, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "keda_metrics_adapter_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			var ns, st string
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "namespace":
					ns = lp.GetValue()
				case "status":
					st = lp.GetValue()
				}
			}
			if ns == namespace && st == status {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestKedaProvider_GetExternalMetricRecordsMetrics(t *testing.T) {
	logger = logr.Discard()

	validSelector := labels.SelectorFromSet(labels.Set{
		kedav1alpha1.ScaledObjectOwnerAnnotation: "my-so",
	})
	missingSOSelector := labels.SelectorFromSet(labels.Set{"other": "value"})
	info := cmprovider.ExternalMetricInfo{Metric: "s0-queue-length"}

	tests := []struct {
		name           string
		namespace      string
		selector       labels.Selector
		client         *fakeMetricsClient
		wantErr        bool
		expectedStatus string
	}{
		{
			name:      "success",
			namespace: "ns-success",
			selector:  validSelector,
			client: &fakeMetricsClient{
				ready: true,
				url:   "keda-operator:9666",
				resp:  &external_metrics.ExternalMetricValueList{},
			},
			wantErr:        false,
			expectedStatus: adaptermetrics.StatusSuccess,
		},
		{
			name:      "grpc not ready",
			namespace: "ns-notready",
			selector:  validSelector,
			client: &fakeMetricsClient{
				ready: false,
				url:   "keda-operator:9666",
			},
			wantErr:        true,
			expectedStatus: adaptermetrics.StatusGRPCNotReady,
		},
		{
			name:      "missing scaledobject label",
			namespace: "ns-missing-so",
			selector:  missingSOSelector,
			client: &fakeMetricsClient{
				ready: true,
				url:   "keda-operator:9666",
			},
			wantErr:        true,
			expectedStatus: adaptermetrics.StatusMissingScaledObject,
		},
		{
			name:      "grpc error",
			namespace: "ns-grpc-err",
			selector:  validSelector,
			client: &fakeMetricsClient{
				ready: true,
				url:   "keda-operator:9666",
				err:   errors.New("backend unavailable"),
			},
			wantErr:        true,
			expectedStatus: adaptermetrics.StatusGRPCError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &KedaProvider{grpcClient: tc.client}
			before := gatherAdapterRequestCount(t, tc.namespace, tc.expectedStatus)

			_, err := p.GetExternalMetric(context.Background(), tc.namespace, tc.selector, info)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			after := gatherAdapterRequestCount(t, tc.namespace, tc.expectedStatus)
			assert.Equal(t, before+1, after)
		})
	}
}
