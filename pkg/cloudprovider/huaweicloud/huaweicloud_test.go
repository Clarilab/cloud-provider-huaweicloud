package huaweicloud

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocache "github.com/patrickmn/go-cache"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	discoveryclient "k8s.io/client-go/kubernetes/typed/discovery/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/common"
	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/config"
	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/utils"
)

// newTestKubeClient returns a kube client whose requests are answered in-process by
// respond, which returns the HTTP status code and the object to encode as JSON.
func newTestKubeClient(t *testing.T, respond func(r *http.Request) (int, interface{})) *corev1.CoreV1Client {
	t.Helper()
	rt := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		status, body := respond(r)
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Type", "application/json")
		rec.WriteHeader(status)
		if err := json.NewEncoder(rec).Encode(body); err != nil {
			return nil, err
		}
		return rec.Result(), nil
	})

	kubeClient, err := corev1.NewForConfig(&rest.Config{
		Host:      "https://kube-apiserver.example.invalid",
		Transport: rt,
	})
	if err != nil {
		t.Fatalf("failed to create kube client: %v", err)
	}
	return kubeClient
}

// serviceResponse returns an API server response for svc.
func serviceResponse(svc *v1.Service) (int, interface{}) {
	svc = svc.DeepCopy()
	svc.APIVersion, svc.Kind = "v1", "Service"
	return http.StatusOK, svc
}

// statusResponse returns an API server error response for err.
func statusResponse(err *apierrors.StatusError) (int, interface{}) {
	st := err.ErrStatus
	st.APIVersion, st.Kind = "v1", "Status"
	return int(st.Code), &st
}

// newTestServiceListener returns a LoadBalancerServiceListener whose kube client answers
// Service GETs in-process: getService receives the requested Service name and returns the
// Service, or nil for a 404. The returned counter counts the Service GETs.
func newTestServiceListener(t *testing.T, getService func(name string) *v1.Service) (*LoadBalancerServiceListener, *atomic.Int32) {
	t.Helper()
	gets := &atomic.Int32{}
	kubeClient := newTestKubeClient(t, func(r *http.Request) (int, interface{}) {
		gets.Add(1)
		name := path.Base(r.URL.Path)
		if svc := getService(name); svc != nil {
			return serviceResponse(svc)
		}
		return statusResponse(apierrors.NewNotFound(v1.Resource("services"), name))
	})
	return &LoadBalancerServiceListener{
		Basic:               Basic{loadbalancerOpts: &config.LoadBalancerOptions{}},
		kubeClient:          kubeClient,
		invalidServiceCache: gocache.New(5*time.Minute, 10*time.Minute),
	}, gets
}

// newTestLBService returns a synthetic LoadBalancer Service.
func newTestLBService(namespace, name string) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       v1.ServiceSpec{Type: v1.ServiceTypeLoadBalancer},
	}
}

func TestDispatcherSkipsServicesBeingDeleted(t *testing.T) {
	const namespace, name = "example-ns", "example-svc"
	deleting := newTestLBService(namespace, name)
	now := metav1.Now()
	deleting.DeletionTimestamp = &now

	tests := []struct {
		name       string
		svc        *v1.Service
		wantHandle int
	}{
		{name: "active service is reconciled", svc: newTestLBService(namespace, name), wantHandle: 1},
		{name: "service being deleted is skipped", svc: deleting, wantHandle: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, gets := newTestServiceListener(t, func(string) *v1.Service { return tt.svc })
			handled := 0
			e.dispatcher(namespace, name, endpointUpdate, func(svc *v1.Service, isDelete bool) {
				handled++
				if isDelete {
					t.Errorf("handle() called with isDelete = true for %s/%s", svc.Namespace, svc.Name)
				}
			})
			if gets.Load() != 1 {
				t.Errorf("service GETs = %d, want 1", gets.Load())
			}
			if handled != tt.wantHandle {
				t.Errorf("handle() calls = %d, want %d", handled, tt.wantHandle)
			}
		})
	}
}

func TestDispatcherNotFoundCache(t *testing.T) {
	const namespace, name = "example-ns", "example-svc"
	tests := []struct {
		eType     string
		wantCache bool
	}{
		{eType: endpointAdded, wantCache: true},
		{eType: endpointUpdate, wantCache: true},
		{eType: endpointDeleted, wantCache: false},
	}
	for _, tt := range tests {
		t.Run(tt.eType, func(t *testing.T) {
			var svc atomic.Pointer[v1.Service]
			e, gets := newTestServiceListener(t, func(string) *v1.Service { return svc.Load() })
			handled := 0
			handle := func(*v1.Service, bool) { handled++ }

			e.dispatcher(namespace, name, tt.eType, handle)
			if _, cached := e.invalidServiceCache.Get(namespace + "/" + name); cached != tt.wantCache {
				t.Fatalf("not-found cached = %v, want %v", cached, tt.wantCache)
			}

			// The Service is recreated with the same name.
			svc.Store(newTestLBService(namespace, name))
			e.dispatcher(namespace, name, tt.eType, handle)
			wantGets, wantHandled := int32(2), 1
			if tt.wantCache {
				wantGets, wantHandled = 1, 0
			}
			if gets.Load() != wantGets || handled != wantHandled {
				t.Fatalf("service GETs, handle() calls = %d, %d; want %d, %d",
					gets.Load(), handled, wantGets, wantHandled)
			}
		})
	}
}

func TestDispatcherLoadBalancerClass(t *testing.T) {
	const namespace, name = "example-ns", "example-svc"
	ours, foreign := LoadBalancerClass, "example.com/other-lb"
	for _, eType := range []string{endpointAdded, endpointUpdate, endpointDeleted} {
		for _, tt := range []struct {
			class      *string
			wantHandle int
		}{
			{class: nil, wantHandle: 1},
			{class: &ours, wantHandle: 1},
			// isSupportedSvc rejects foreign classes for every event type.
			{class: &foreign, wantHandle: 0},
		} {
			t.Run(eType+"/"+utils.ToString(tt.class), func(t *testing.T) {
				svc := newTestLBService(namespace, name)
				svc.Spec.LoadBalancerClass = tt.class
				e, _ := newTestServiceListener(t, func(string) *v1.Service { return svc })
				handled := 0
				e.dispatcher(namespace, name, eType, func(*v1.Service, bool) { handled++ })
				if handled != tt.wantHandle {
					t.Errorf("handle() calls = %d, want %d", handled, tt.wantHandle)
				}
			})
		}
	}
}

func TestDispatcherCachesOnlyNotFoundErrors(t *testing.T) {
	const namespace, name = "example-ns", "example-svc"
	tests := []struct {
		name      string
		err       *apierrors.StatusError
		wantCache bool
	}{
		{name: "404", err: apierrors.NewNotFound(v1.Resource("services"), name), wantCache: true},
		{
			// Only the status code counts, not the wording of the message.
			name: "other error mentioning not found",
			err:  apierrors.NewInternalError(errors.New("example: backend not found")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &LoadBalancerServiceListener{
				Basic: Basic{loadbalancerOpts: &config.LoadBalancerOptions{}},
				kubeClient: newTestKubeClient(t, func(*http.Request) (int, interface{}) {
					return statusResponse(tt.err)
				}),
				invalidServiceCache: gocache.New(5*time.Minute, 10*time.Minute),
			}
			e.dispatcher(namespace, name, endpointUpdate, func(*v1.Service, bool) {
				t.Error("handle() called although the Service GET failed")
			})
			if _, cached := e.invalidServiceCache.Get(namespace + "/" + name); cached != tt.wantCache {
				t.Errorf("not-found cached = %v, want %v", cached, tt.wantCache)
			}
		})
	}
}

func TestForgetInvalidService(t *testing.T) {
	e, _ := newTestServiceListener(t, func(string) *v1.Service { return nil })
	const key, otherKey = "example-ns/example-svc", "example-ns/other-svc"
	e.invalidServiceCache.Set(key, "not found", time.Minute)
	e.invalidServiceCache.Set(otherKey, "not found", time.Minute)

	e.forgetInvalidService(cache.DeletedFinalStateUnknown{Key: key})
	e.forgetInvalidService(nil)
	e.forgetInvalidService((*v1.Service)(nil))
	if _, ok := e.invalidServiceCache.Get(key); !ok {
		t.Fatal("non-Service objects evicted the cache entry")
	}

	e.forgetInvalidService(newTestLBService("example-ns", "example-svc"))
	if _, ok := e.invalidServiceCache.Get(key); ok {
		t.Error("cache entry of the added/updated Service was not evicted")
	}
	if _, ok := e.invalidServiceCache.Get(otherKey); !ok {
		t.Error("cache entry of another Service was evicted")
	}
}

func TestServiceNameFromSlice(t *testing.T) {
	tests := []struct {
		name   string
		slice  *discoveryv1.EndpointSlice
		want   string
		wantOK bool
	}{
		{
			name: "slice with service-name label",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-abcde",
					Namespace: "default",
					Labels: map[string]string{
						discoveryv1.LabelServiceName: "example-svc",
					},
				},
			},
			want:   "example-svc",
			wantOK: true,
		},
		{
			name: "slice without labels is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-fghij",
					Namespace: "default",
				},
			},
			want:   "",
			wantOK: false,
		},
		{
			name: "slice with empty service-name label is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-klmno",
					Namespace: "default",
					Labels: map[string]string{
						discoveryv1.LabelServiceName: "",
					},
				},
			},
			want:   "",
			wantOK: false,
		},
		{
			name: "slice with other labels but no service-name is ignored",
			slice: &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "example-svc-pqrst",
					Namespace: "default",
					Labels: map[string]string{
						"example.io/other": "value",
					},
				},
			},
			want:   "",
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := serviceNameFromSlice(tt.slice)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("serviceNameFromSlice() = %q, %v; want %q, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestServiceKeyFromSliceObj(t *testing.T) {
	labeledSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "example-svc-abcde",
			Namespace: "example-ns",
			Labels: map[string]string{
				discoveryv1.LabelServiceName: "example-svc",
			},
		},
	}
	unlabeledSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "example-custom-slice",
			Namespace: "example-ns",
		},
	}
	otherObj := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "example-svc", Namespace: "example-ns"},
	}

	tests := []struct {
		name          string
		obj           interface{}
		wantNamespace string
		wantName      string
		wantOK        bool
	}{
		{
			name:          "endpoint slice",
			obj:           labeledSlice,
			wantNamespace: "example-ns",
			wantName:      "example-svc",
			wantOK:        true,
		},
		{
			name: "tombstone wrapping an endpoint slice",
			obj: cache.DeletedFinalStateUnknown{
				Key: "example-ns/example-svc-abcde",
				Obj: labeledSlice,
			},
			wantNamespace: "example-ns",
			wantName:      "example-svc",
			wantOK:        true,
		},
		{
			name: "tombstone wrapping a non-slice object",
			obj: cache.DeletedFinalStateUnknown{
				Key: "example-ns/example-svc",
				Obj: otherObj,
			},
		},
		{
			name: "tombstone wrapping nil",
			obj:  cache.DeletedFinalStateUnknown{Key: "example-ns/example-svc-abcde"},
		},
		{
			name: "unrelated type",
			obj:  otherObj,
		},
		{
			name: "nil object",
			obj:  nil,
		},
		{
			name: "typed nil endpoint slice",
			obj:  (*discoveryv1.EndpointSlice)(nil),
		},
		{
			name: "endpoint slice without service-name label",
			obj:  unlabeledSlice,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			namespace, name, ok := serviceKeyFromSliceObj(tt.obj)
			if namespace != tt.wantNamespace || name != tt.wantName || ok != tt.wantOK {
				t.Errorf("serviceKeyFromSliceObj() = %q, %q, %v; want %q, %q, %v",
					namespace, name, ok, tt.wantNamespace, tt.wantName, tt.wantOK)
			}
		})
	}
}

func TestServiceFromObj(t *testing.T) {
	svc := newTestLBService("example-ns", "example-svc")
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "example-svc-abcde", Namespace: "example-ns"},
	}

	tests := []struct {
		name string
		obj  interface{}
		want *v1.Service
	}{
		{name: "service", obj: svc, want: svc},
		{
			name: "tombstone wrapping a service",
			obj:  cache.DeletedFinalStateUnknown{Key: "example-ns/example-svc", Obj: svc},
			want: svc,
		},
		{
			name: "tombstone wrapping a non-service object",
			obj:  cache.DeletedFinalStateUnknown{Key: "example-ns/example-svc-abcde", Obj: slice},
		},
		{name: "tombstone wrapping nil", obj: cache.DeletedFinalStateUnknown{Key: "example-ns/example-svc"}},
		{
			name: "tombstone wrapping a typed nil service",
			obj:  cache.DeletedFinalStateUnknown{Key: "example-ns/example-svc", Obj: (*v1.Service)(nil)},
		},
		{name: "unrelated type", obj: slice},
		{name: "nil object", obj: nil},
		{name: "typed nil service", obj: (*v1.Service)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := serviceFromObj(tt.obj)
			if got != tt.want || ok != (tt.want != nil) {
				t.Errorf("serviceFromObj() = %p, %v; want %p, %v", got, ok, tt.want, tt.want != nil)
			}
		})
	}
}

// jobQueue is a fake pool submit function that only queues jobs, so that tests can run
// them deterministically.
type jobQueue struct {
	jobs []common.JobHandle
}

func (q *jobQueue) submit(job common.JobHandle, _ func()) bool {
	q.jobs = append(q.jobs, job)
	return true
}

// runNext runs and removes the oldest queued job.
func (q *jobQueue) runNext(t *testing.T) {
	t.Helper()
	if len(q.jobs) == 0 {
		t.Fatal("no queued job")
	}
	job := q.jobs[0]
	q.jobs = q.jobs[1:]
	job()
}

func TestMergeSliceEventTypes(t *testing.T) {
	tests := []struct {
		cur, next, want string
	}{
		{cur: "", next: endpointAdded, want: endpointAdded},
		{cur: "", next: endpointUpdate, want: endpointUpdate},
		{cur: "", next: endpointDeleted, want: endpointDeleted},
		{cur: endpointAdded, next: endpointUpdate, want: endpointUpdate},
		{cur: endpointUpdate, next: endpointAdded, want: endpointAdded},
		{cur: endpointUpdate, next: endpointDeleted, want: endpointDeleted},
		{cur: endpointDeleted, next: endpointUpdate, want: endpointDeleted},
		{cur: endpointDeleted, next: endpointAdded, want: endpointDeleted},
	}
	for _, tt := range tests {
		if got := mergeSliceEventTypes(tt.cur, tt.next); got != tt.want {
			t.Errorf("mergeSliceEventTypes(%q, %q) = %q, want %q", tt.cur, tt.next, got, tt.want)
		}
	}
}

func TestSliceReconcileQueueCoalesces(t *testing.T) {
	var q sliceReconcileQueue
	var jobs jobQueue
	const key, otherKey = "example-ns/example-svc", "example-ns/other-svc"

	var runs []string
	var duringRun []bool
	var fn func(string)
	fn = func(eType string) {
		runs = append(runs, eType)
		if len(runs) == 1 {
			// Events while the job runs are merged into exactly one more run.
			duringRun = append(duringRun,
				q.schedule(key, endpointUpdate, jobs.submit, fn),
				q.schedule(key, endpointAdded, jobs.submit, fn))
		}
	}

	if !q.schedule(key, endpointUpdate, jobs.submit, fn) {
		t.Fatal("first schedule() = false, want true")
	}
	// Events while the job is queued are merged into its first run.
	if q.schedule(key, endpointDeleted, jobs.submit, fn) || q.schedule(key, endpointUpdate, jobs.submit, fn) {
		t.Fatal("schedule() while queued = true, want false")
	}
	if !q.schedule(otherKey, endpointUpdate, jobs.submit, func(string) {}) {
		t.Fatal("schedule() for a different key = false, want true")
	}
	if len(jobs.jobs) != 2 {
		t.Fatalf("queued jobs = %d, want 2", len(jobs.jobs))
	}

	jobs.runNext(t)
	if want := []string{endpointDeleted, endpointAdded}; len(runs) != 2 || runs[0] != want[0] || runs[1] != want[1] {
		t.Fatalf("runs = %v, want %v", runs, want)
	}
	if len(duringRun) != 2 || duringRun[0] || duringRun[1] {
		t.Fatalf("schedule() results while running = %v, want [false false]", duringRun)
	}
	if len(jobs.jobs) != 1 {
		t.Fatalf("queued jobs = %d, want 1 (only the other key)", len(jobs.jobs))
	}
	// The key is released once its job has nothing left to do.
	if !q.schedule(key, endpointUpdate, jobs.submit, fn) {
		t.Fatal("schedule() after the job finished = false, want true")
	}
}

func TestSliceReconcileQueueReleasesKeyOnPanic(t *testing.T) {
	var q sliceReconcileQueue
	const key = "example-ns/example-svc"
	expectPanic := func(what string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: panic was swallowed", what)
			}
		}()
		f()
	}

	expectPanic("submit", func() {
		q.schedule(key, endpointUpdate, func(common.JobHandle, func()) bool { panic("example submit failure") }, func(string) {})
	})

	var jobs jobQueue
	if !q.schedule(key, endpointUpdate, jobs.submit, func(string) { panic("example reconcile failure") }) {
		t.Fatal("key not released after submit panicked")
	}
	expectPanic("fn", func() { jobs.runNext(t) })

	if !q.schedule(key, endpointUpdate, jobs.submit, func(string) {}) {
		t.Fatal("key not released after fn panicked")
	}
}

func TestSliceReconcileQueueReleasesKeyOnRejectedSubmit(t *testing.T) {
	const key = "example-ns/example-svc"
	stoppedPool := common.NewExecutePool(1)
	stoppedPool.Start()
	stoppedPool.Stop()

	rejects := map[string]func(common.JobHandle, func()) bool{
		"rejecting submit": func(common.JobHandle, func()) bool { return false },
		"stopped pool":     stoppedPool.SubmitWithOnDrop,
	}
	for name, reject := range rejects {
		t.Run(name, func(t *testing.T) {
			var q sliceReconcileQueue
			ran := false
			if q.schedule(key, endpointUpdate, reject, func(string) { ran = true }) {
				t.Fatal("schedule() with a rejected submit = true, want false")
			}
			var jobs jobQueue
			if !q.schedule(key, endpointUpdate, jobs.submit, func(string) {}) {
				t.Fatal("key not released after the job was rejected")
			}
			if ran {
				t.Error("rejected job ran")
			}
		})
	}
}

func TestSliceReconcileQueueReleasesKeyOnDroppedJob(t *testing.T) {
	const key = "example-ns/example-svc"
	pool := common.NewExecutePool(1)
	pool.Start()

	// Occupy the only worker, so that the reconcile job stays queued until Stop drops it.
	blockerStarted, releaseBlocker := make(chan struct{}), make(chan struct{})
	pool.Submit(func() {
		close(blockerStarted)
		<-releaseBlocker
	})
	defer close(releaseBlocker)
	waitFor(t, blockerStarted, "blocker start")

	var q sliceReconcileQueue
	var ran atomic.Bool
	if !q.schedule(key, endpointUpdate, pool.SubmitWithOnDrop, func(string) { ran.Store(true) }) {
		t.Fatal("schedule() = false, want true")
	}
	pool.Stop()

	var jobs jobQueue
	if !q.schedule(key, endpointUpdate, jobs.submit, func(string) {}) {
		t.Fatal("key not released after the queued job was dropped")
	}
	if ran.Load() {
		t.Error("dropped job ran")
	}
}

// startTestPool starts a real common.ExecutePool and stops it when the test ends. The
// returned submit function counts the submitted jobs and signals on done after each job
// (including all its runs) returned.
func startTestPool(t *testing.T, workers int) (submit func(common.JobHandle, func()) bool, submitted *atomic.Int32,
	done chan struct{}) {
	t.Helper()
	pool := common.NewExecutePool(workers)
	pool.Start()
	t.Cleanup(pool.Stop)

	submitted = &atomic.Int32{}
	done = make(chan struct{}, 1024)
	submit = func(job common.JobHandle, onDrop func()) bool {
		submitted.Add(1)
		return pool.SubmitWithOnDrop(func() {
			job()
			done <- struct{}{}
		}, onDrop)
	}
	return submit, submitted, done
}

// waitFor fails the test if ch does not deliver within a generous bound.
func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestSliceReconcileQueueExecutePool(t *testing.T) {
	const key, otherKey = "example-ns/example-svc", "example-ns/other-svc"
	const events = 10

	t.Run("events while queued run once", func(t *testing.T) {
		submit, submitted, done := startTestPool(t, 1)
		var q sliceReconcileQueue

		// Occupy the only worker so that all events arrive while the job is queued.
		blockerStarted, releaseBlocker := make(chan struct{}), make(chan struct{})
		submit(func() {
			close(blockerStarted)
			<-releaseBlocker
		}, nil)
		waitFor(t, blockerStarted, "blocker start")

		var runs atomic.Int32
		for i := 0; i < events; i++ {
			if got := q.schedule(key, endpointUpdate, submit, func(string) { runs.Add(1) }); got != (i == 0) {
				t.Fatalf("schedule() #%d = %v, want %v", i, got, i == 0)
			}
		}
		close(releaseBlocker)
		waitFor(t, done, "blocker")
		waitFor(t, done, "reconcile job")

		if runs.Load() != 1 || submitted.Load() != 2 {
			t.Fatalf("runs, submitted jobs = %d, %d; want 1, 2", runs.Load(), submitted.Load())
		}
	})

	t.Run("events on an idle pool", func(t *testing.T) {
		submit, submitted, done := startTestPool(t, 2)
		var q sliceReconcileQueue

		// Events can race the start of the job, but the job cannot finish before all of
		// them are scheduled, so they cause at most one more run.
		release := make(chan struct{})
		var runs atomic.Int32
		fn := func(string) {
			runs.Add(1)
			<-release
		}
		for i := 0; i < events; i++ {
			q.schedule(key, endpointUpdate, submit, fn)
		}
		close(release)
		waitFor(t, done, "reconcile job")

		if r := runs.Load(); r < 1 || r > 2 || submitted.Load() != 1 {
			t.Fatalf("runs, submitted jobs = %d, %d; want 1 or 2, 1", r, submitted.Load())
		}
	})

	t.Run("events while running cause exactly one more run", func(t *testing.T) {
		submit, submitted, done := startTestPool(t, 2)
		var q sliceReconcileQueue

		started, release := make(chan struct{}), make(chan struct{})
		var mu sync.Mutex
		var runs []string
		fn := func(eType string) {
			mu.Lock()
			runs = append(runs, eType)
			first := len(runs) == 1
			mu.Unlock()
			if first {
				close(started)
				<-release
			}
		}

		if !q.schedule(key, endpointUpdate, submit, fn) {
			t.Fatal("first schedule() = false, want true")
		}
		waitFor(t, started, "first run")
		for i := 0; i < events; i++ {
			eType := endpointUpdate
			if i == events/2 {
				eType = endpointDeleted
			}
			if q.schedule(key, eType, submit, fn) {
				t.Fatalf("schedule() #%d while running = true, want false", i)
			}
		}
		close(release)
		waitFor(t, done, "reconcile job")

		mu.Lock()
		defer mu.Unlock()
		if want := []string{endpointUpdate, endpointDeleted}; len(runs) != 2 || runs[0] != want[0] || runs[1] != want[1] {
			t.Fatalf("runs = %v, want %v", runs, want)
		}
		if submitted.Load() != 1 {
			t.Fatalf("submitted jobs = %d, want 1", submitted.Load())
		}
	})

	t.Run("different keys run in parallel", func(t *testing.T) {
		submit, _, done := startTestPool(t, 2)
		var q sliceReconcileQueue

		release := make(chan struct{})
		started := map[string]chan struct{}{key: make(chan struct{}), otherKey: make(chan struct{})}
		for k, ch := range started {
			q.schedule(k, endpointUpdate, submit, func(string) {
				close(ch)
				<-release
			})
		}
		// Both runs block until released, so both starting proves they run in parallel.
		waitFor(t, started[key], "run of "+key)
		waitFor(t, started[otherKey], "run of "+otherKey)
		close(release)
		waitFor(t, done, "first job")
		waitFor(t, done, "second job")
	})

	t.Run("concurrent events are neither run concurrently nor lost", func(t *testing.T) {
		submit, submitted, done := startTestPool(t, 4)
		var q sliceReconcileQueue
		keys := []string{key, otherKey}

		type keyState struct {
			version  atomic.Int32 // bumped before every event
			inFlight atomic.Int32
			lastSeen atomic.Int32 // version seen by the latest run
		}
		states := map[string]*keyState{key: {}, otherKey: {}}
		fns := map[string]func(string){}
		for _, k := range keys {
			st := states[k]
			fns[k] = func(string) {
				if st.inFlight.Add(1) != 1 {
					t.Errorf("concurrent runs for one key")
				}
				st.lastSeen.Store(st.version.Load())
				st.inFlight.Add(-1)
			}
		}

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					k := keys[i%len(keys)]
					states[k].version.Add(1)
					q.schedule(k, endpointUpdate, submit, fns[k])
				}
			}()
		}
		wg.Wait()
		for i := int32(0); i < submitted.Load(); i++ {
			waitFor(t, done, "reconcile jobs")
		}

		for _, k := range keys {
			if v, seen := states[k].version.Load(), states[k].lastSeen.Load(); seen != v {
				t.Errorf("%s: last run saw version %d, want %d (event lost)", k, seen, v)
			}
		}
	})
}

func TestSliceEventHandlers(t *testing.T) {
	const namespace, name = "example-ns", "example-svc"
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "example-svc-abcde",
			Namespace: namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: name},
		},
	}
	tombstone := cache.DeletedFinalStateUnknown{Key: namespace + "/example-svc-abcde", Obj: slice}

	tests := []struct {
		name        string
		exists      bool
		events      func(h cache.ResourceEventHandlerFuncs)
		wantJobs    int
		wantCached  bool
		wantHandled int
	}{
		{
			name:     "slice delete after its service is not negative-cached",
			events:   func(h cache.ResourceEventHandlerFuncs) { h.DeleteFunc(slice) },
			wantJobs: 1,
		},
		{
			name:     "tombstone delete dispatches the owning service",
			events:   func(h cache.ResourceEventHandlerFuncs) { h.DeleteFunc(tombstone) },
			wantJobs: 1,
		},
		{
			name:       "slice update after its service is negative-cached",
			events:     func(h cache.ResourceEventHandlerFuncs) { h.UpdateFunc(slice, slice) },
			wantJobs:   1,
			wantCached: true,
		},
		{
			name: "update coalesced with a delete is not negative-cached",
			events: func(h cache.ResourceEventHandlerFuncs) {
				h.UpdateFunc(slice, slice)
				h.DeleteFunc(slice)
				h.AddFunc(slice)
			},
			wantJobs: 1,
		},
		{
			name:   "duplicate events reconcile once",
			exists: true,
			events: func(h cache.ResourceEventHandlerFuncs) {
				h.AddFunc(slice)
				h.UpdateFunc(slice, slice)
				h.DeleteFunc(tombstone)
			},
			wantJobs:    1,
			wantHandled: 1,
		},
		{
			name:   "non-slice objects are ignored",
			exists: true,
			events: func(h cache.ResourceEventHandlerFuncs) {
				h.AddFunc(newTestLBService(namespace, name))
				h.DeleteFunc(cache.DeletedFinalStateUnknown{Key: namespace + "/" + name})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, gets := newTestServiceListener(t, func(string) *v1.Service {
				if tt.exists {
					return newTestLBService(namespace, name)
				}
				return nil
			})
			var jobs jobQueue
			e.submitSliceReconcile = jobs.submit
			handled := 0
			tt.events(e.sliceEventHandlers(func(*v1.Service, bool) { handled++ }))

			if len(jobs.jobs) != tt.wantJobs {
				t.Fatalf("queued jobs = %d, want %d", len(jobs.jobs), tt.wantJobs)
			}
			for len(jobs.jobs) > 0 {
				jobs.runNext(t)
			}
			if gets.Load() != int32(tt.wantJobs) {
				t.Errorf("service GETs = %d, want %d", gets.Load(), tt.wantJobs)
			}
			if _, cached := e.invalidServiceCache.Get(namespace + "/" + name); cached != tt.wantCached {
				t.Errorf("not-found cached = %v, want %v", cached, tt.wantCached)
			}
			if handled != tt.wantHandled {
				t.Errorf("handle() calls = %d, want %d", handled, tt.wantHandled)
			}
		})
	}
}

func TestListWatchPassesResourceVersionThrough(t *testing.T) {
	type request struct{ path, resourceVersion, watch string }
	var mu sync.Mutex
	var requests []request
	cfg := &rest.Config{
		Host: "https://kube-apiserver.example.invalid",
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			requests = append(requests, request{r.URL.Path, r.URL.Query().Get("resourceVersion"), r.URL.Query().Get("watch")})
			mu.Unlock()
			// Only the requests matter, so every request fails.
			return nil, errors.New("example: no API server")
		}),
	}
	kubeClient, err := corev1.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	discoveryClient, err := discoveryclient.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	listWatches := []struct {
		name, path string
		lw         *cache.ListWatch
	}{
		{name: "endpoint slices", path: "/apis/discovery.k8s.io/v1/endpointslices", lw: endpointSliceListWatch(discoveryClient)},
		{name: "services", path: "/api/v1/services", lw: serviceListWatch(kubeClient)},
		{name: "nodes", path: "/api/v1/nodes", lw: nodeListWatch(kubeClient)},
	}
	for _, tt := range listWatches {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			// "" and "0" are what the reflector uses for relists after compaction and for
			// the initial list; they must not be replaced with a fixed version.
			for _, rv := range []string{"", "0", "12345"} {
				mu.Lock()
				requests = nil
				mu.Unlock()

				_, _ = tt.lw.ListWithContextFunc(ctx, metav1.ListOptions{ResourceVersion: rv})
				if w, err := tt.lw.WatchFuncWithContext(ctx, metav1.ListOptions{ResourceVersion: rv}); err == nil {
					w.Stop()
				}

				want := []request{{tt.path, rv, ""}, {tt.path, rv, "true"}}
				mu.Lock()
				got := slices.Clone(requests)
				mu.Unlock()
				if !slices.Equal(got, want) {
					t.Errorf("resourceVersion %q: requests = %+v, want %+v", rv, got, want)
				}
			}
		})
	}
}

func TestListenerStopFunc(t *testing.T) {
	newListeners := func() (*LoadBalancerServiceListener, *SecurityGroupListener) {
		return &LoadBalancerServiceListener{stopChannel: make(chan struct{}), goroutinePool: common.NewExecutePool(1)},
			&SecurityGroupListener{stopChannel: make(chan struct{})}
	}
	isClosed := func(ch chan struct{}) bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}

	t.Run("not started", func(t *testing.T) {
		// Standby replicas get the stop callback without ever leading; they must still
		// be able to start the listeners when they take over.
		listener, secListener := newListeners()
		var started atomic.Bool
		listenerStopFunc(&started, listener, secListener)()
		if isClosed(listener.stopChannel) || isClosed(secListener.stopChannel) {
			t.Error("stop channels closed on a replica that never started the listeners")
		}
		if !listener.goroutinePool.Submit(func() {}) {
			t.Error("pool stopped on a replica that never started the listeners")
		}
	})

	t.Run("started", func(t *testing.T) {
		listener, secListener := newListeners()
		var started atomic.Bool
		started.Store(true)
		stop := listenerStopFunc(&started, listener, secListener)
		// OnNewLeader and OnStoppedLeading can both call it.
		stop()
		stop()
		if !isClosed(listener.stopChannel) || !isClosed(secListener.stopChannel) {
			t.Error("stop channels not closed")
		}
		if listener.goroutinePool.Submit(func() {}) {
			t.Error("pool accepted a job after the listeners were stopped")
		}
	})

	t.Run("informers are stopped before the pool", func(t *testing.T) {
		// The pool is not started, so the queued job stays queued and its onDrop runs
		// synchronously inside the pool's Stop: it observes which informers were
		// already stopped at that time.
		listener, secListener := newListeners()
		var poolStopped, informersStopped atomic.Bool
		if !listener.goroutinePool.SubmitWithOnDrop(func() { t.Error("queued job ran") }, func() {
			poolStopped.Store(true)
			informersStopped.Store(isClosed(listener.stopChannel) && isClosed(secListener.stopChannel))
		}) {
			t.Fatal("SubmitWithOnDrop() = false, want true")
		}
		var started atomic.Bool
		started.Store(true)
		listenerStopFunc(&started, listener, secListener)()
		if !poolStopped.Load() {
			t.Fatal("pool was not stopped")
		}
		if !informersStopped.Load() {
			t.Error("pool was stopped before both informer stop channels were closed")
		}
	})
}

func TestLeaderCallbacks(t *testing.T) {
	const (
		ownIdentity   = "example-host_00000000-0000-4000-8000-000000000001"
		otherIdentity = "other-host_00000000-0000-4000-8000-000000000002"
		// Foreign identities that contain our hostname or our whole identity.
		hostPrefixIdentity  = "example-host0_00000000-0000-4000-8000-000000000003"
		containsOwnIdentity = "other-" + ownIdentity
	)
	newCallbacks := func() (*atomic.Bool, func() []string, leaderelection.LeaderCallbacks) {
		var mu sync.Mutex
		calls := []string{}
		record := func(call string) func() {
			return func() {
				mu.Lock()
				defer mu.Unlock()
				calls = append(calls, call)
			}
		}
		get := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(calls)
		}
		var started atomic.Bool
		cb := leaderCallbacks(ownIdentity, &started, &listenerLeadership{}, func(context.Context) { record("start")() }, record("stop"), record("exit"))
		return &started, get, cb
	}

	tests := []struct {
		name    string
		events  func(cb leaderelection.LeaderCallbacks)
		want    []string
		started bool
	}{
		{
			name: "leader loses the lease: stop, then exit",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnNewLeader(ownIdentity)
				cb.OnStartedLeading(context.Background())
				cb.OnStoppedLeading()
			},
			want:    []string{"start", "stop", "exit"},
			started: true,
		},
		{
			// client-go reports the foreign leader right before OnStoppedLeading; the
			// replica stops and exits on the first of them, exit is not repeated.
			name: "leader sees another leader, then loses the lease: stop and exit once",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(otherIdentity)
				cb.OnStoppedLeading()
			},
			want:    []string{"start", "stop", "exit", "stop"},
			started: true,
		},
		{
			// A stale report from the standby phase arriving after the replica started
			// leading must not leave a leader with stopped listeners.
			name: "leader sees another leader without losing the lease: stop and exit",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(otherIdentity)
				cb.OnNewLeader(otherIdentity)
			},
			want:    []string{"start", "stop", "exit", "stop"},
			started: true,
		},
		{
			name: "leader sees a leader whose identity starts with its hostname: stop and exit",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(hostPrefixIdentity)
			},
			want:    []string{"start", "stop", "exit"},
			started: true,
		},
		{
			name: "leader sees a leader whose identity contains its identity: stop and exit",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(containsOwnIdentity)
			},
			want:    []string{"start", "stop", "exit"},
			started: true,
		},
		{
			// After a foreign leader stopped the listeners, a late OnStartedLeading must
			// not start them again.
			name: "OnStartedLeading after a foreign leader stopped the listeners: no restart",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(otherIdentity)
				cb.OnStartedLeading(context.Background())
			},
			want:    []string{"start", "stop", "exit"},
			started: true,
		},
		{
			name: "leader sees itself: no stop",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(ownIdentity)
			},
			want:    []string{"start"},
			started: true,
		},
		{
			name: "standby sees a new leader: no stop, no exit",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnNewLeader(otherIdentity)
				cb.OnNewLeader(hostPrefixIdentity)
				cb.OnNewLeader(containsOwnIdentity)
				cb.OnNewLeader(ownIdentity)
			},
			want: []string{},
		},
		{
			// OnStoppedLeading always means the lease was held and lost.
			name:   "stopped without started listeners: no stop, exit",
			events: func(cb leaderelection.LeaderCallbacks) { cb.OnStoppedLeading() },
			want:   []string{"exit"},
		},
		{
			// client-go runs OnStartedLeading in a goroutine, which may run after the
			// lease was already lost.
			name: "OnStartedLeading after OnStoppedLeading: exit, listeners not started",
			events: func(cb leaderelection.LeaderCallbacks) {
				cb.OnStoppedLeading()
				cb.OnStartedLeading(context.Background())
				cb.OnNewLeader(otherIdentity)
			},
			want: []string{"exit"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			started, calls, cb := newCallbacks()
			tt.events(cb)
			if got := calls(); !slices.Equal(got, tt.want) {
				t.Errorf("calls = %q, want %q", got, tt.want)
			}
			if started.Load() != tt.started {
				t.Errorf("started = %v, want %v", started.Load(), tt.started)
			}
		})
	}

	t.Run("concurrent OnStartedLeading and OnStoppedLeading", func(t *testing.T) {
		// Whichever runs first: exit is always called, and listeners that were started
		// are also stopped.
		for i := 0; i < 100; i++ {
			started, calls, cb := newCallbacks()
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); cb.OnStartedLeading(context.Background()) }()
			go func() { defer wg.Done(); cb.OnStoppedLeading() }()
			wg.Wait()
			got := calls()
			if !slices.Contains(got, "exit") {
				t.Fatalf("iteration %d: calls = %q, want exit", i, got)
			}
			if slices.Contains(got, "start") != slices.Contains(got, "stop") || slices.Contains(got, "start") != started.Load() {
				t.Fatalf("iteration %d: calls = %q, started = %v; started listeners must be stopped", i, got, started.Load())
			}
		}
	})
}

func TestListenerElectionConfig(t *testing.T) {
	// A renewing leader gives up about RetryPeriod + RenewDeadline after its last
	// successful renew; a standby may acquire LeaseDuration after observing it.
	if listenerRenewDeadline+listenerRetryPeriod > listenerLeaseDuration {
		t.Errorf("renewDeadline (%s) + retryPeriod (%s) > leaseDuration (%s): leases can overlap",
			listenerRenewDeadline, listenerRetryPeriod, listenerLeaseDuration)
	}

	lock := &resourcelock.LeaseLock{
		LockConfig: resourcelock.ResourceLockConfig{Identity: "example-host_00000000-0000-0000-0000-000000000000"},
	}
	callbacks := leaderelection.LeaderCallbacks{
		OnStartedLeading: func(context.Context) {},
		OnStoppedLeading: func() {},
	}
	cfg := listenerElectionConfig(lock, callbacks)
	if cfg.Name != "endpoint-slice-listener" {
		// Renaming the lease lets old and new replicas lead at the same time during
		// rolling upgrades.
		t.Errorf("lease name = %q, want endpoint-slice-listener", cfg.Name)
	}
	if _, err := leaderelection.NewLeaderElector(cfg); err != nil {
		t.Errorf("NewLeaderElector() rejected the listener election config: %v", err)
	}
}
