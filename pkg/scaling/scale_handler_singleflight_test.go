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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kedav1alpha1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/kedacore/keda/v2/pkg/mock/mock_client"
	"github.com/kedacore/keda/v2/pkg/scalers/authentication"
	"github.com/kedacore/keda/v2/pkg/scaling/cache"
)

func newCronScaledObject(name, namespace string, generation int64) *kedav1alpha1.ScaledObject {
	return &kedav1alpha1.ScaledObject{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  namespace,
			Generation: generation,
		},
		Spec: kedav1alpha1.ScaledObjectSpec{
			ScaleTargetRef: &kedav1alpha1.ScaleTarget{
				Name: "target-deploy",
			},
			Triggers: []kedav1alpha1.ScaleTriggers{
				{
					Type: "cron",
					Metadata: map[string]string{
						"timezone":        "UTC",
						"start":           "0 * * * *",
						"end":             "59 * * * *",
						"desiredReplicas": "2",
					},
				},
			},
		},
		Status: kedav1alpha1.ScaledObjectStatus{
			ScaleTargetGVKR: &kedav1alpha1.GroupVersionKindResource{
				Group:    "apps",
				Version:  "v1",
				Kind:     "Deployment",
				Resource: "deployments",
			},
		},
	}
}

func newTargetDeployment(name, namespace string) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
				},
			},
		},
	}
}

func TestPerformGetScalersCache_SingleflightCoalescesConcurrentMisses(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := mock_client.NewMockClient(ctrl)

	so := newCronScaledObject("sf-so", "default", 1)
	dep := newTargetDeployment("target-deploy", "default")

	var soGetCalls atomic.Int32
	var depGetCalls atomic.Int32
	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "sf-so", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			soGetCalls.Add(1)
			time.Sleep(25 * time.Millisecond)
			*obj.(*kedav1alpha1.ScaledObject) = *so.DeepCopy()
			return nil
		}).AnyTimes()
	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "target-deploy", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			depGetCalls.Add(1)
			*obj.(*appsv1.Deployment) = *dep.DeepCopy()
			return nil
		}).AnyTimes()

	h := &scaleHandler{
		client:               mockClient,
		scalerCaches:         map[string]*cache.ScalersCache{},
		scalerCachesLock:     &sync.RWMutex{},
		recorder:             events.NewFakeRecorder(10),
		authClientSet:        &authentication.AuthClientSet{},
		globalHTTPTimeout:    5 * time.Second,
		kubernetesAPITimeout: 5 * time.Second,
	}

	const concurrency = 16
	results := make([]*cache.ScalersCache, concurrency)
	errs := make([]error, concurrency)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range concurrency {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = h.getScalersCacheForScaledObject(context.Background(), "sf-so", "default")
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range concurrency {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
		assert.Same(t, results[0], results[i])
	}
	assert.Equal(t, int32(1), soGetCalls.Load(), "expected singleflight to coalesce ScaledObject Get calls")
	assert.Equal(t, int32(1), depGetCalls.Load(), "expected singleflight to coalesce target Deployment Get calls")
}

func TestPerformGetScalersCache_CallerCancelDoesNotAbortSiblings(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockClient := mock_client.NewMockClient(ctrl)

	so := newCronScaledObject("sf-cancel", "default", 1)
	dep := newTargetDeployment("target-deploy", "default")

	buildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	var startedOnce sync.Once

	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "sf-cancel", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			startedOnce.Do(func() { close(buildStarted) })
			<-releaseBuild
			*obj.(*kedav1alpha1.ScaledObject) = *so.DeepCopy()
			return nil
		}).Times(1)
	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "target-deploy", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			*obj.(*appsv1.Deployment) = *dep.DeepCopy()
			return nil
		}).Times(1)

	h := &scaleHandler{
		client:               mockClient,
		scalerCaches:         map[string]*cache.ScalersCache{},
		scalerCachesLock:     &sync.RWMutex{},
		recorder:             events.NewFakeRecorder(10),
		authClientSet:        &authentication.AuthClientSet{},
		globalHTTPTimeout:    5 * time.Second,
		kubernetesAPITimeout: 5 * time.Second,
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	err1Ch := make(chan error, 1)
	go func() {
		_, err := h.getScalersCacheForScaledObject(ctx1, "sf-cancel", "default")
		err1Ch <- err
	}()

	<-buildStarted

	res2Ch := make(chan *cache.ScalersCache, 1)
	err2Ch := make(chan error, 1)
	go func() {
		sc, err := h.getScalersCacheForScaledObject(context.Background(), "sf-cancel", "default")
		res2Ch <- sc
		err2Ch <- err
	}()

	// Give caller 2 a moment to attach to the in-flight build, then cancel caller 1.
	time.Sleep(15 * time.Millisecond)
	cancel1()

	require.ErrorIs(t, <-err1Ch, context.Canceled)

	close(releaseBuild)
	require.NoError(t, <-err2Ch)
	require.NotNil(t, <-res2Ch)
}

func BenchmarkPerformGetScalersCache_ConcurrentMiss(b *testing.B) {
	ctrl := gomock.NewController(b)
	mockClient := mock_client.NewMockClient(ctrl)

	so := newCronScaledObject("bench-so", "default", 1)
	dep := newTargetDeployment("target-deploy", "default")

	var buildCalls atomic.Int64
	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "bench-so", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			buildCalls.Add(1)
			time.Sleep(2 * time.Millisecond)
			*obj.(*kedav1alpha1.ScaledObject) = *so.DeepCopy()
			return nil
		}).AnyTimes()
	mockClient.EXPECT().Get(gomock.Any(), types.NamespacedName{Name: "target-deploy", Namespace: "default"}, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ types.NamespacedName, obj client.Object, _ ...client.GetOption) error {
			*obj.(*appsv1.Deployment) = *dep.DeepCopy()
			return nil
		}).AnyTimes()

	h := &scaleHandler{
		client:               mockClient,
		scalerCaches:         map[string]*cache.ScalersCache{},
		scalerCachesLock:     &sync.RWMutex{},
		recorder:             events.NewFakeRecorder(1024),
		authClientSet:        &authentication.AuthClientSet{},
		globalHTTPTimeout:    5 * time.Second,
		kubernetesAPITimeout: 5 * time.Second,
	}

	const concurrency = 16
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		_ = h.ClearScalersCache(context.Background(), so)
		b.StartTimer()

		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = h.getScalersCacheForScaledObject(context.Background(), "bench-so", "default")
			}()
		}
		wg.Wait()
	}
	b.ReportMetric(float64(buildCalls.Load())/float64(b.N), "builds/op")
}
