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

package scaling

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	v2 "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/metrics/pkg/apis/external_metrics"

	kedav1alpha1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	mock_scalers "github.com/kedacore/keda/v2/pkg/mock/mock_scaler"
	"github.com/kedacore/keda/v2/pkg/scalers"
	"github.com/kedacore/keda/v2/pkg/scalers/scalersconfig"
	"github.com/kedacore/keda/v2/pkg/scaling/cache"
)

func buildMultiTriggerScaledJobHarness(tb testing.TB, triggerCount int, perTriggerDelay time.Duration) (*scaleHandler, *kedav1alpha1.ScaledJob, []string) {
	tb.Helper()
	ctrl := gomock.NewController(tb)
	recorder := events.NewFakeRecorder(32)

	maxReplicas := int32(100)
	sj := &kedav1alpha1.ScaledJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "parallel-sj",
			Namespace:  "default",
			Generation: 1,
		},
		Spec: kedav1alpha1.ScaledJobSpec{
			MaxReplicaCount: &maxReplicas,
		},
	}

	builders := make([]cache.ScalerBuilder, 0, triggerCount)
	expectedNames := make([]string, 0, triggerCount)
	for i := range triggerCount {
		metricName := fmt.Sprintf("queue-metric-%d", i)
		expectedNames = append(expectedNames, metricName)
		specs := []v2.MetricSpec{createMetricSpec(5, metricName)}
		val := scalers.GenerateMetricInMili(metricName, float64(10+i))

		ms := mock_scalers.NewMockScaler(ctrl)
		ms.EXPECT().GetMetricSpecForScaling(gomock.Any()).Return(specs).AnyTimes()
		ms.EXPECT().GetMetricsAndActivity(gomock.Any(), metricName).
			DoAndReturn(func(_ context.Context, _ string) ([]external_metrics.ExternalMetricValue, bool, error) {
				if perTriggerDelay > 0 {
					time.Sleep(perTriggerDelay)
				}
				return []external_metrics.ExternalMetricValue{val}, true, nil
			}).AnyTimes()

		cfg := scalersconfig.ScalerConfig{
			TriggerName:  fmt.Sprintf("trigger-%d", i),
			TriggerIndex: i,
		}
		builders = append(builders, cache.ScalerBuilder{
			Scaler:       ms,
			ScalerConfig: cfg,
		})
	}

	key := kedav1alpha1.GenerateIdentifier("ScaledJob", sj.Namespace, sj.Name)
	sc := &cache.ScalersCache{
		Scalers:                  builders,
		ScalableObjectGeneration: sj.Generation,
		Recorder:                 recorder,
	}

	h := &scaleHandler{
		scalerCaches:     map[string]*cache.ScalersCache{key: sc},
		scalerCachesLock: &sync.RWMutex{},
		recorder:         recorder,
	}
	return h, sj, expectedNames
}

func TestGetScaledJobMetrics_PollsTriggersInParallelAndPreservesOrder(t *testing.T) {
	const triggerCount = 5
	const perTriggerDelay = 40 * time.Millisecond

	h, sj, expectedNames := buildMultiTriggerScaledJobHarness(t, triggerCount, perTriggerDelay)

	start := time.Now()
	metrics, isErr, activeTriggers := h.getScaledJobMetrics(context.Background(), sj)
	elapsed := time.Since(start)

	require.False(t, isErr)
	require.Len(t, metrics, triggerCount)
	assert.Equal(t, expectedNames, activeTriggers)
	assert.Equal(t, expectedNames, sj.Status.ExternalMetricNames)
	// Serial polling would take >= 200ms; parallel polling completes near ~40ms.
	assert.Less(t, elapsed, 150*time.Millisecond, "expected parallel trigger polling to complete well below serial sum")
}

func TestGetScaledJobMetrics_HandlesClosedCacheSafely(t *testing.T) {
	h, sj, _ := buildMultiTriggerScaledJobHarness(t, 2, 0)
	key := kedav1alpha1.GenerateIdentifier("ScaledJob", sj.Namespace, sj.Name)
	sc := h.scalerCaches[key]
	// Close the cached ScalersCache before polling; GetMetricSpecForScalingForScaler
	// should observe ErrCacheClosed without returning a scaler error.
	ctrl := gomock.NewController(t)
	for i := range sc.Scalers {
		ms := mock_scalers.NewMockScaler(ctrl)
		ms.EXPECT().Close(gomock.Any()).Return(nil).Times(1)
		sc.Scalers[i].Scaler = ms
	}
	sc.Close(context.Background())

	metrics, isErr, activeTriggers := h.getScaledJobMetrics(context.Background(), sj)
	assert.False(t, isErr)
	assert.Empty(t, metrics)
	assert.Empty(t, activeTriggers)
}

func BenchmarkGetScaledJobMetrics_MultiTrigger(b *testing.B) {
	h, sj, _ := buildMultiTriggerScaledJobHarness(b, 8, 5*time.Millisecond)
	b.ResetTimer()
	for range b.N {
		metrics, isErr, _ := h.getScaledJobMetrics(context.Background(), sj)
		if isErr || len(metrics) != 8 {
			b.Fatalf("unexpected result: isErr=%v len=%d", isErr, len(metrics))
		}
	}
}
