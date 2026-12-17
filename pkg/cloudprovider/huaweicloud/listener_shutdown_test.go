/*
Copyright 2024 The Kubernetes Authors.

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

package huaweicloud

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/common"
)

// shutdownHarness runs the real endpoint-slice-listener election (client-go, with the
// production timings of listenerElectionConfig) against a fake clientset and records
// the listener callbacks.
type shutdownHarness struct {
	client  kubernetes.Interface
	runtime *listenerRuntime
	pool    *common.ExecutePool
	started atomic.Bool
	starts  atomic.Int32
	stops   atomic.Int32
	exits   atomic.Int32
}

const (
	shutdownTestIdentity      = "example-cp1_00000000-0000-4000-8000-00000000000a"
	shutdownTestOtherIdentity = "example-cp2_00000000-0000-4000-8000-00000000000b"
)

func startShutdownHarness(t *testing.T, client kubernetes.Interface, drainTimeout time.Duration) *shutdownHarness {
	t.Helper()
	h := &shutdownHarness{client: client, pool: common.NewExecutePool(2)}
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: kubeSystemNamespace, Name: listenerLeaseName},
		Client:     client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: shutdownTestIdentity},
	}
	leadership := &listenerLeadership{}
	// Like listenerStopFunc: stop the pool (the informers are not started here).
	stop := func() {
		h.stops.Add(1)
		h.pool.Stop()
	}
	callbacks := leaderCallbacks(shutdownTestIdentity, &h.started, leadership, func(context.Context) {
		h.starts.Add(1)
		h.pool.Start()
	}, stop, func() { h.exits.Add(1) })
	h.runtime = startListenerElection(lock, callbacks, &h.started, leadership, stop, h.pool)
	h.runtime.drainTimeout = drainTimeout
	t.Cleanup(func() {
		// Make sure the election goroutine ends even if a test failed early.
		h.runtime.cancel()
		<-h.runtime.done
	})
	return h
}

func (h *shutdownHarness) holder(t *testing.T) string {
	t.Helper()
	holder, err := h.leaseHolder()
	if err != nil {
		t.Fatalf("get lease: %v", err)
	}
	return holder
}

// leaseHolder returns the lease holder without a *testing.T, for use outside the test
// goroutine (t.Fatalf must not be called from other goroutines).
func (h *shutdownHarness) leaseHolder() (string, error) {
	lease, err := h.client.CoordinationV1().Leases(kubeSystemNamespace).Get(context.Background(),
		listenerLeaseName, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	return ptr.Deref(lease.Spec.HolderIdentity, ""), nil
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestListenerShutdownReleasesTheLease(t *testing.T) {
	h := startShutdownHarness(t, fake.NewClientset(), listenerDrainTimeout)
	waitUntil(t, "the listeners to start", func() bool { return h.started.Load() && h.starts.Load() == 1 })
	if got := h.holder(t); got != shutdownTestIdentity {
		t.Fatalf("lease holder = %q, want %q", got, shutdownTestIdentity)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := h.runtime.shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	// The election must end at once, not after RetryPeriod or LeaseDuration.
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("shutdown took %s, want well below the 10s RetryPeriod", elapsed)
	}
	if got := h.holder(t); got != "" {
		t.Errorf("lease holder after shutdown = %q, want empty (released)", got)
	}
	if h.stops.Load() < 1 {
		t.Errorf("listeners not stopped")
	}
	if h.exits.Load() != 0 {
		t.Errorf("exit called %d times during a shutdown, want 0", h.exits.Load())
	}
}

func TestListenerShutdownOnStandby(t *testing.T) {
	now := metav1.NewMicroTime(time.Now())
	client := fake.NewClientset(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: kubeSystemNamespace, Name: listenerLeaseName},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       ptr.To(shutdownTestOtherIdentity),
			LeaseDurationSeconds: ptr.To(int32(listenerLeaseDuration / time.Second)),
			AcquireTime:          &now,
			RenewTime:            &now,
		},
	})
	h := startShutdownHarness(t, client, listenerDrainTimeout)
	// Give the election time to observe the foreign lease.
	time.Sleep(200 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := h.runtime.shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("standby shutdown took %s, want < 2s", elapsed)
	}
	if h.starts.Load() != 0 || h.stops.Load() != 0 || h.exits.Load() != 0 {
		t.Errorf("starts/stops/exits = %d/%d/%d, want 0/0/0", h.starts.Load(), h.stops.Load(), h.exits.Load())
	}
	if got := h.holder(t); got != shutdownTestOtherIdentity {
		t.Errorf("lease holder = %q, want the other replica %q untouched", got, shutdownTestOtherIdentity)
	}
}

func TestListenerShutdownDrainTimeout(t *testing.T) {
	const drainTimeout = 200 * time.Millisecond
	h := startShutdownHarness(t, fake.NewClientset(), drainTimeout)
	waitUntil(t, "the listeners to start", func() bool { return h.started.Load() && h.starts.Load() == 1 })

	// A load balancer update that runs longer than the drain timeout.
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	running := make(chan struct{})
	if !h.pool.Submit(func() {
		close(running)
		<-release
	}) {
		t.Fatal("submit failed")
	}
	<-running

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := h.runtime.shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < drainTimeout {
		t.Errorf("shutdown returned after %s, want it to wait the %s drain timeout for the running job", elapsed, drainTimeout)
	}
	if elapsed > 2*time.Second {
		t.Errorf("shutdown took %s, want about the %s drain timeout", elapsed, drainTimeout)
	}
	if got := h.holder(t); got != "" {
		t.Errorf("lease holder after shutdown = %q, want empty (released despite the running job)", got)
	}
	if h.exits.Load() != 0 {
		t.Errorf("exit called %d times during a shutdown, want 0", h.exits.Load())
	}
}

func TestListenerShutdownWaitsForRunningJobs(t *testing.T) {
	h := startShutdownHarness(t, fake.NewClientset(), 5*time.Second)
	waitUntil(t, "the listeners to start", func() bool { return h.started.Load() && h.starts.Load() == 1 })

	// The lease must only be released after the running job returned, so that this
	// replica no longer calls the ELB API when the next leader starts.
	var holderWhenJobEnded atomic.Value
	var holderErr atomic.Value
	running := make(chan struct{})
	if !h.pool.Submit(func() {
		close(running)
		time.Sleep(300 * time.Millisecond)
		holder, err := h.leaseHolder()
		if err != nil {
			holderErr.Store(err)
		}
		holderWhenJobEnded.Store(holder)
	}) {
		t.Fatal("submit failed")
	}
	<-running

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.runtime.shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if err, _ := holderErr.Load().(error); err != nil {
		t.Fatalf("get lease in the running job: %v", err)
	}
	if got, _ := holderWhenJobEnded.Load().(string); got != shutdownTestIdentity {
		t.Errorf("lease holder when the running job ended = %q, want still %q (released only after the drain)",
			got, shutdownTestIdentity)
	}
	if got := h.holder(t); got != "" {
		t.Errorf("lease holder after shutdown = %q, want empty", got)
	}
}

func TestLeaderCallbacksDuringShutdown(t *testing.T) {
	type replica struct {
		started              atomic.Bool
		state                listenerLeadership
		starts, stops, exits atomic.Int32
		cb                   leaderelection.LeaderCallbacks
	}
	newReplica := func() *replica {
		r := &replica{}
		r.cb = leaderCallbacks(shutdownTestIdentity, &r.started, &r.state, func(context.Context) { r.starts.Add(1) },
			func() { r.stops.Add(1) }, func() { r.exits.Add(1) })
		return r
	}
	newLeader := func(t *testing.T) *replica {
		r := newReplica()
		r.cb.OnNewLeader(shutdownTestIdentity)
		r.cb.OnStartedLeading(context.Background())
		if !r.started.Load() || r.starts.Load() != 1 {
			t.Fatal("listeners not started")
		}
		return r
	}

	t.Run("leader: stopped leading for shutdown does not exit", func(t *testing.T) {
		r := newLeader(t)
		if !r.state.beginShutdown(&r.started) {
			t.Fatal("beginShutdown did not report the started listeners")
		}
		r.cb.OnStoppedLeading()
		if r.exits.Load() != 0 || r.stops.Load() != 1 {
			t.Errorf("exits/stops = %d/%d, want 0/1", r.exits.Load(), r.stops.Load())
		}
	})

	t.Run("leader: another leader during shutdown does not exit", func(t *testing.T) {
		r := newLeader(t)
		r.state.beginShutdown(&r.started)
		r.cb.OnNewLeader(shutdownTestOtherIdentity)
		if r.exits.Load() != 0 {
			t.Errorf("exits = %d, want 0", r.exits.Load())
		}
	})

	t.Run("standby: shutdown does not start, stop or exit", func(t *testing.T) {
		r := newReplica()
		r.cb.OnNewLeader(shutdownTestOtherIdentity)
		if r.state.beginShutdown(&r.started) {
			t.Fatal("beginShutdown reported started listeners on a standby")
		}
		// client-go calls OnStoppedLeading when Run returns, also on a standby.
		r.cb.OnStoppedLeading()
		// A late OnStartedLeading must not start the listeners anymore.
		r.cb.OnStartedLeading(context.Background())
		if r.starts.Load() != 0 || r.stops.Load() != 0 || r.exits.Load() != 0 {
			t.Errorf("starts/stops/exits = %d/%d/%d, want 0/0/0", r.starts.Load(), r.stops.Load(), r.exits.Load())
		}
	})

	t.Run("lease loss without shutdown still exits", func(t *testing.T) {
		r := newLeader(t)
		r.cb.OnStoppedLeading()
		if r.exits.Load() != 1 || r.stops.Load() != 1 {
			t.Errorf("exits/stops = %d/%d, want 1/1", r.exits.Load(), r.stops.Load())
		}
	})
}

// apiRequestCounter is a loopback API server that answers every request with 500 and
// counts the requests.
func apiRequestCounter(t *testing.T) (*rest.Config, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "synthetic failure", http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	return &rest.Config{Host: srv.URL}, &requests
}

func TestEndpointListenerDoesNotStartAfterStop(t *testing.T) {
	restConfig, requests := apiRequestCounter(t)
	pool := common.NewExecutePool(1)
	e := &LoadBalancerServiceListener{
		Basic:         Basic{restConfig: restConfig},
		stopChannel:   make(chan struct{}),
		goroutinePool: pool,
	}
	// Shutdown stops the listeners between OnStartedLeading and onSuccess.
	e.stopListenerSlice()
	pool.Stop()

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.startEndpointListener(func(*v1.Service, bool) { t.Error("handle called") })
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("startEndpointListener did not return for a stopped listener")
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("API requests = %d, want 0 for a stopped listener", n)
	}
	if pool.Submit(func() {}) {
		t.Error("pool accepts jobs, want it to stay stopped")
	}
}

func TestEndpointListenerStopsWhileRetrying(t *testing.T) {
	restConfig, requests := apiRequestCounter(t)
	e := &LoadBalancerServiceListener{
		Basic:         Basic{restConfig: restConfig},
		stopChannel:   make(chan struct{}),
		goroutinePool: common.NewExecutePool(1),
	}
	t.Cleanup(e.goroutinePool.Stop)

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.startEndpointListener(func(*v1.Service, bool) {})
	}()
	// The EndpointSlice list fails, so the listener waits listenerRetryInterval (5s).
	waitUntil(t, "the first API request", func() bool { return requests.Load() > 0 })
	start := time.Now()
	e.stopListenerSlice()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("startEndpointListener kept retrying after the stop")
	}
	if elapsed := time.Since(start); elapsed >= listenerRetryInterval {
		t.Errorf("returned after %s, want before the %s retry interval", elapsed, listenerRetryInterval)
	}
}

func TestSecurityGroupListenerDoesNotStartAfterStop(t *testing.T) {
	// kubeClient is nil: starting the informer would panic.
	s := &SecurityGroupListener{securityGroupID: "sg-example", stopChannel: make(chan struct{})}
	s.stopSecurityGroupListener()
	s.startSecurityGroupListener()
}
