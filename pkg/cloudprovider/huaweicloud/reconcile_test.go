/*
Copyright 2026 The Kubernetes Authors.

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
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	cloudprovider "k8s.io/cloud-provider"

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/cloudprovider/huaweicloud/wrapper"
	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/common"
	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/config"
	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/utils/mutexkv"
)

// testLBStatus uses an address from the documentation range 192.0.2.0/24.
var testLBStatus = &v1.LoadBalancerStatus{Ingress: []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}}

const (
	testNamespace = "example-ns"
	testName      = "example-svc"
	testUID       = types.UID("00000000-0000-4000-8000-000000000001")
	testOtherUID  = types.UID("00000000-0000-4000-8000-000000000002")
	testNodesReq  = "GET /api/v1/nodes"
	testSvcReq    = "GET /api/v1/namespaces/" + testNamespace + "/services/" + testName
)

// newTestReconcileService returns the synthetic Service of the reconcile tests.
func newTestReconcileService(uid types.UID, resourceVersion string, deleting bool) *v1.Service {
	svc := newTestLBService(testNamespace, testName)
	svc.UID, svc.ResourceVersion = uid, resourceVersion
	svc.Annotations = map[string]string{ElbClass: "shared"}
	if deleting {
		now := metav1.Now()
		svc.DeletionTimestamp = &now
	}
	return svc
}

// fakeLoadBalancerReconciler records the load balancer operations called by
// reconcileServiceLoadBalancer.
type fakeLoadBalancerReconciler struct {
	updateErr error
	deleteErr error
	// recreateFresh and recreateErr are returned by recreateLoadBalancer; a nil
	// recreateFresh without error means that the Service was skipped.
	recreateFresh *v1.Service
	recreateErr   error

	calls []string
	// updateBackendsOnly is backendsOnly of the context passed to UpdateLoadBalancer.
	updateBackendsOnly bool
	nodes              []*v1.Node  // passed to UpdateLoadBalancer
	recreated          *v1.Service // passed to recreateLoadBalancer
	deleted            *v1.Service // passed to EnsureLoadBalancerDeleted
	patched            *v1.Service // passed to updateService
}

func (f *fakeLoadBalancerReconciler) isSupportedSvc(*v1.Service) bool { return true }

func (f *fakeLoadBalancerReconciler) GetLoadBalancer(context.Context, string, *v1.Service) (*v1.LoadBalancerStatus, bool, error) {
	f.calls = append(f.calls, "GetLoadBalancer")
	return testLBStatus, true, nil
}

func (f *fakeLoadBalancerReconciler) recreateLoadBalancer(_ context.Context, _ string, service *v1.Service,
	_ []*v1.Node) (*v1.Service, *v1.LoadBalancerStatus, error) {
	f.calls = append(f.calls, "recreateLoadBalancer")
	f.recreated = service
	if f.recreateErr != nil || f.recreateFresh == nil {
		return nil, nil, f.recreateErr
	}
	return f.recreateFresh, testLBStatus, nil
}

func (f *fakeLoadBalancerReconciler) UpdateLoadBalancer(ctx context.Context, _ string, _ *v1.Service, nodes []*v1.Node) error {
	f.calls = append(f.calls, "UpdateLoadBalancer")
	f.nodes = nodes
	f.updateBackendsOnly = backendsOnly(ctx)
	return f.updateErr
}

func (f *fakeLoadBalancerReconciler) EnsureLoadBalancerDeleted(_ context.Context, _ string, service *v1.Service) error {
	f.calls = append(f.calls, "EnsureLoadBalancerDeleted")
	f.deleted = service
	return f.deleteErr
}

func (f *fakeLoadBalancerReconciler) sendEvent(reason, _ string, _ *v1.Service) {
	f.calls = append(f.calls, "sendEvent "+reason)
}

func (f *fakeLoadBalancerReconciler) sendWarningEvent(reason, _ string, _ *v1.Service) {
	f.calls = append(f.calls, "sendWarningEvent "+reason)
}

func (f *fakeLoadBalancerReconciler) updateService(service *v1.Service, lbStatus *v1.LoadBalancerStatus) {
	f.calls = append(f.calls, "updateService")
	f.patched = service
	if lbStatus != testLBStatus {
		panic("updateService() called with an unexpected status")
	}
}

// withTestLBClass sets spec.loadBalancerClass to the class of this provider: the service
// controller ignores such Services, so only the listener creates and deletes their load
// balancer.
func withTestLBClass(svc *v1.Service) *v1.Service {
	class := LoadBalancerClass
	svc.Spec.LoadBalancerClass = &class
	return svc
}

func TestReconcileServiceLoadBalancer(t *testing.T) {
	// The reconciled object is a snapshot at resourceVersion 1, the API server has 2.
	// stale has no loadBalancerClass (the service controller creates and deletes its load
	// balancer), staleClassed has ours (the listener does).
	stale := newTestReconcileService(testUID, "1", false)
	staleClassed := withTestLBClass(newTestReconcileService(testUID, "1", false))
	fresh := withTestLBClass(newTestReconcileService(testUID, "2", false))

	lbNotFound := status.Error(codes.NotFound, "example: load balancer not found")
	noListener := errors.New("error, can not find a listener matching example-port")
	updateOnly := []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer"}
	recreateCalled := []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer", "recreateLoadBalancer"}
	recreated := append(slices.Clone(recreateCalled), "updateService")

	tests := []struct {
		name          string
		service       *v1.Service
		isDelete      bool
		updateErr     error
		deleteErr     error
		recreateFresh *v1.Service
		recreateErr   error
		nodesErr      *apierrors.StatusError
		wantCalls     []string
	}{
		{
			name:      "update",
			service:   stale,
			wantCalls: []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer", "GetLoadBalancer", "updateService"},
		},
		{
			name:      "service being deleted is skipped",
			service:   newTestReconcileService(testUID, "1", true),
			wantCalls: []string{},
		},
		{
			name:      "delete",
			service:   staleClassed,
			isDelete:  true,
			wantCalls: []string{"EnsureLoadBalancerDeleted"},
		},
		{
			// The service controller deletes it (finalizer); deleting it from the listener as
			// well would race with it from another pod.
			name:      "delete without class is left to the service controller",
			service:   stale,
			isDelete:  true,
			wantCalls: []string{},
		},
		{
			name:      "failed delete sends an event",
			service:   staleClassed,
			isDelete:  true,
			deleteErr: errors.New("example delete failure"),
			wantCalls: []string{"EnsureLoadBalancerDeleted", "sendWarningEvent DeleteLoadBalancer"},
		},
		{
			name:      "other update error does not recreate",
			service:   stale,
			updateErr: errors.New("example update failure"),
			wantCalls: updateOnly,
		},
		{
			name:          "missing load balancer is recreated and the fresh service patched",
			service:       staleClassed,
			updateErr:     lbNotFound,
			recreateFresh: fresh,
			wantCalls:     recreated,
		},
		{
			name:          "missing listener is recreated and the fresh service patched",
			service:       staleClassed,
			updateErr:     noListener,
			recreateFresh: fresh,
			wantCalls:     recreated,
		},
		{
			// The service controller creates it; creating it here as well created two ELBs
			// with the same name when both ran at the same time in different pods.
			name:      "missing load balancer without class is left to the service controller",
			service:   stale,
			updateErr: lbNotFound,
			wantCalls: updateOnly,
		},
		{
			name:      "missing listener without class is left to the service controller",
			service:   stale,
			updateErr: noListener,
			wantCalls: updateOnly,
		},
		{
			name:      "skipped recreate does not patch",
			service:   staleClassed,
			updateErr: lbNotFound,
			wantCalls: recreateCalled,
		},
		{
			name:        "failed recreate does not patch",
			service:     staleClassed,
			updateErr:   noListener,
			recreateErr: errors.New("example ensure failure"),
			wantCalls:   recreateCalled,
		},
		{
			// client-go returns an empty list on errors, which must not be applied.
			name:      "node list error does not update",
			service:   stale,
			nodesErr:  apierrors.NewInternalError(errors.New("example internal error")),
			wantCalls: []string{"sendWarningEvent UpdateLoadBalancerFailed"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			requests := []string{}
			kubeClient := newTestKubeClient(t, func(r *http.Request) (int, interface{}) {
				req := r.Method + " " + r.URL.Path
				mu.Lock()
				requests = append(requests, req)
				mu.Unlock()
				switch {
				case req == testNodesReq && tt.nodesErr != nil:
					return statusResponse(tt.nodesErr)
				case req == testNodesReq:
					return http.StatusOK, &v1.NodeList{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
						Items:    []v1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "example-node-1"}}},
					}
				}
				t.Errorf("unexpected request %s", req)
				return statusResponse(apierrors.NewNotFound(v1.Resource("unexpected"), r.URL.Path))
			})
			lb := &fakeLoadBalancerReconciler{
				updateErr:     tt.updateErr,
				deleteErr:     tt.deleteErr,
				recreateFresh: tt.recreateFresh,
				recreateErr:   tt.recreateErr,
			}

			reconcileServiceLoadBalancer(context.Background(), lb, kubeClient, "example-cluster", tt.service, tt.isDelete)

			if strings.Join(lb.calls, ", ") != strings.Join(tt.wantCalls, ", ") {
				t.Errorf("calls = %q, want %q", lb.calls, tt.wantCalls)
			}
			wantRequests := []string{}
			if slices.Contains(tt.wantCalls, "UpdateLoadBalancer") || tt.nodesErr != nil {
				wantRequests = append(wantRequests, testNodesReq)
			}
			mu.Lock()
			defer mu.Unlock()
			if strings.Join(requests, ", ") != strings.Join(wantRequests, ", ") {
				t.Errorf("kube requests = %q, want %q", requests, wantRequests)
			}

			if slices.Contains(tt.wantCalls, "UpdateLoadBalancer") &&
				(len(lb.nodes) != 1 || lb.nodes[0].Name != "example-node-1") {
				t.Errorf("UpdateLoadBalancer() nodes = %v, want [example-node-1]", lb.nodes)
			}
			if slices.Contains(tt.wantCalls, "EnsureLoadBalancerDeleted") && lb.deleted != tt.service {
				t.Errorf("EnsureLoadBalancerDeleted() got %p, want the reconciled service %p", lb.deleted, tt.service)
			}
			if slices.Contains(tt.wantCalls, "recreateLoadBalancer") && lb.recreated != tt.service {
				t.Errorf("recreateLoadBalancer() got %p, want the reconciled service %p", lb.recreated, tt.service)
			}
			switch {
			case slices.Contains(tt.wantCalls, "recreateLoadBalancer"):
				// The status must be patched based on the fresh object, not the stale one.
				if slices.Contains(tt.wantCalls, "updateService") && lb.patched != tt.recreateFresh {
					t.Errorf("updateService() got %p, want the fresh service %p", lb.patched, tt.recreateFresh)
				}
			case slices.Contains(tt.wantCalls, "updateService"):
				if lb.patched != tt.service {
					t.Errorf("updateService() got %p, want the reconciled service %p", lb.patched, tt.service)
				}
			}
		})
	}
}

// recordingMutex is a keyMutex for single-goroutine tests that records which keys are
// held. Like mutexkv it is not reentrant: locking a held key fails the test (it would
// deadlock in production).
type recordingMutex struct {
	t    *testing.T
	mu   sync.Mutex
	held map[string]bool
}

func (m *recordingMutex) Lock(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held[key] {
		m.t.Errorf("Lock(%q) while it is held: the per-service lock is not reentrant", key)
	}
	m.held[key] = true
}

func (m *recordingMutex) Unlock(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.held[key] {
		m.t.Errorf("Unlock(%q) while it is not held", key)
	}
	delete(m.held, key)
}

func (m *recordingMutex) isHeld(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.held[key]
}

// fakeLBProvider is a cloudprovider.LoadBalancer that records EnsureLoadBalancer calls
// and whether the per-service lock was held at that time.
type fakeLBProvider struct {
	ensureErr error
	// isHeld reports whether the per-service lock of the test Service is held.
	isHeld func() bool
	// onDelete is called by EnsureLoadBalancerDeleted.
	onDelete func()

	mu             sync.Mutex
	ensured        []*v1.Service
	ensureUnlocked bool
}

func (*fakeLBProvider) GetLoadBalancer(context.Context, string, *v1.Service) (*v1.LoadBalancerStatus, bool, error) {
	return testLBStatus, true, nil
}

func (*fakeLBProvider) GetLoadBalancerName(context.Context, string, *v1.Service) string {
	return "example-lb"
}

func (p *fakeLBProvider) EnsureLoadBalancer(_ context.Context, _ string, service *v1.Service, _ []*v1.Node) (*v1.LoadBalancerStatus, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensured = append(p.ensured, service)
	if p.isHeld != nil && !p.isHeld() {
		p.ensureUnlocked = true
	}
	if p.ensureErr != nil {
		return nil, p.ensureErr
	}
	return testLBStatus, nil
}

func (*fakeLBProvider) UpdateLoadBalancer(context.Context, string, *v1.Service, []*v1.Node) error {
	return nil
}

func (p *fakeLBProvider) EnsureLoadBalancerDeleted(context.Context, string, *v1.Service) error {
	if p.onDelete != nil {
		p.onDelete()
	}
	return nil
}

func (p *fakeLBProvider) ensuredServices() []*v1.Service {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.ensured)
}

// newTestCloudProvider returns a CloudProvider whose shared load balancer provider is
// provider and whose kube client answers in-process with respond.
func newTestCloudProvider(t *testing.T, lock keyMutex, provider cloudprovider.LoadBalancer,
	respond func(r *http.Request) (int, interface{})) *CloudProvider {
	t.Helper()
	return &CloudProvider{
		Basic: Basic{
			loadbalancerOpts: &config.LoadBalancerOptions{},
			kubeClient:       newTestKubeClient(t, respond),
			mutexLock:        lock,
		},
		providers: map[LoadBalanceVersion]cloudprovider.LoadBalancer{VersionShared: provider},
	}
}

func TestRecreateLoadBalancer(t *testing.T) {
	stale := newTestReconcileService(testUID, "1", false)
	notSupported := newTestReconcileService(testUID, "2", false)
	notSupported.Spec.Type = v1.ServiceTypeClusterIP

	tests := []struct {
		name      string
		get       func() (int, interface{})
		ensureErr error
		wantFresh bool
		wantErr   bool
	}{
		{
			name:      "fresh service is recreated",
			get:       func() (int, interface{}) { return serviceResponse(newTestReconcileService(testUID, "2", false)) },
			wantFresh: true,
		},
		{
			name: "deleted service is not recreated",
			get: func() (int, interface{}) {
				return statusResponse(apierrors.NewNotFound(v1.Resource("services"), testName))
			},
		},
		{
			name: "service being deleted is not recreated",
			get:  func() (int, interface{}) { return serviceResponse(newTestReconcileService(testUID, "2", true)) },
		},
		{
			name: "recreated service is not recreated for the old one",
			get:  func() (int, interface{}) { return serviceResponse(newTestReconcileService(testOtherUID, "3", false)) },
		},
		{
			name: "service read error does not recreate",
			get: func() (int, interface{}) {
				return statusResponse(apierrors.NewInternalError(errors.New("example internal error")))
			},
		},
		{
			name: "service no longer supported is not recreated",
			get:  func() (int, interface{}) { return serviceResponse(notSupported) },
		},
		{
			name:      "ensure error is returned",
			get:       func() (int, interface{}) { return serviceResponse(newTestReconcileService(testUID, "2", false)) },
			ensureErr: errors.New("example ensure failure"),
			wantErr:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := serviceLockKey(stale)
			lock := &recordingMutex{t: t, held: map[string]bool{}}
			provider := &fakeLBProvider{ensureErr: tt.ensureErr, isHeld: func() bool { return lock.isHeld(key) }}
			var gets, unlockedGets atomic.Int32
			h := newTestCloudProvider(t, lock, provider, func(r *http.Request) (int, interface{}) {
				if req := r.Method + " " + r.URL.Path; req != testSvcReq {
					t.Errorf("unexpected request %s", req)
				}
				gets.Add(1)
				if !lock.isHeld(key) {
					unlockedGets.Add(1)
				}
				return tt.get()
			})

			fresh, lbStatus, err := h.recreateLoadBalancer(context.Background(), "example-cluster", stale, nil)

			if gets.Load() != 1 || unlockedGets.Load() != 0 {
				t.Errorf("service GETs = %d (%d without the per-service lock), want 1 with the lock",
					gets.Load(), unlockedGets.Load())
			}
			if lock.isHeld(key) {
				t.Error("per-service lock still held after recreateLoadBalancer() returned")
			}
			if (err != nil) != tt.wantErr {
				t.Errorf("recreateLoadBalancer() error = %v, want error: %v", err, tt.wantErr)
			}
			ensured := provider.ensuredServices()
			wantEnsure := tt.wantFresh || tt.ensureErr != nil
			if wantEnsure != (len(ensured) == 1) || len(ensured) > 1 {
				t.Fatalf("EnsureLoadBalancer() calls = %d, want called: %v", len(ensured), wantEnsure)
			}
			if provider.ensureUnlocked {
				t.Error("EnsureLoadBalancer() called without the per-service lock")
			}
			if wantEnsure && (ensured[0].ResourceVersion != "2" || ensured[0].UID != testUID) {
				t.Errorf("EnsureLoadBalancer() got %+v, want the fresh service (resourceVersion 2)", ensured[0])
			}
			if tt.wantFresh {
				if fresh != ensured[0] || lbStatus != testLBStatus {
					t.Errorf("recreateLoadBalancer() = %p, %v, want the ensured service %p and its status",
						fresh, lbStatus, ensured[0])
				}
			} else if fresh != nil || lbStatus != nil {
				t.Errorf("recreateLoadBalancer() = %+v, %v, want nil", fresh, lbStatus)
			}
		})
	}
}

func TestEnsureLoadBalancerLocks(t *testing.T) {
	svc := newTestReconcileService(testUID, "1", false)
	key := serviceLockKey(svc)
	lock := &recordingMutex{t: t, held: map[string]bool{}}
	provider := &fakeLBProvider{isHeld: func() bool { return lock.isHeld(key) }}
	h := newTestCloudProvider(t, lock, provider, func(r *http.Request) (int, interface{}) {
		t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		return statusResponse(apierrors.NewNotFound(v1.Resource("unexpected"), r.URL.Path))
	})

	lbStatus, err := h.EnsureLoadBalancer(context.Background(), "example-cluster", svc, nil)
	if err != nil || lbStatus != testLBStatus {
		t.Fatalf("EnsureLoadBalancer() = %v, %v, want the provider status", lbStatus, err)
	}
	if ensured := provider.ensuredServices(); len(ensured) != 1 || ensured[0] != svc || provider.ensureUnlocked {
		t.Errorf("provider EnsureLoadBalancer() calls = %v (without lock: %v), want the service once with the lock",
			ensured, provider.ensureUnlocked)
	}
	if lock.isHeld(key) {
		t.Error("per-service lock still held after EnsureLoadBalancer() returned")
	}
}

// TestRecreateLoadBalancerWaitsForDelete runs a recreate while EnsureLoadBalancerDeleted
// holds the real per-service lock and deletes the Service: the recreate must read the
// Service only after the deletion and therefore not recreate the load balancer.
func TestRecreateLoadBalancerWaitsForDelete(t *testing.T) {
	stale := newTestReconcileService(testUID, "1", false)
	var serviceDeleted atomic.Bool
	deleteStarted, releaseDelete := make(chan struct{}), make(chan struct{})
	provider := &fakeLBProvider{onDelete: func() {
		close(deleteStarted)
		<-releaseDelete
		serviceDeleted.Store(true)
	}}
	h := newTestCloudProvider(t, mutexkv.NewMutexKV(), provider, func(r *http.Request) (int, interface{}) {
		if serviceDeleted.Load() {
			return statusResponse(apierrors.NewNotFound(v1.Resource("services"), testName))
		}
		return serviceResponse(newTestReconcileService(testUID, "2", false))
	})

	deleteDone := make(chan error, 1)
	go func() { deleteDone <- h.EnsureLoadBalancerDeleted(context.Background(), "example-cluster", stale) }()
	waitFor(t, deleteStarted, "EnsureLoadBalancerDeleted to hold the lock")

	type result struct {
		fresh *v1.Service
		err   error
	}
	recreateDone := make(chan result, 1)
	go func() {
		fresh, _, err := h.recreateLoadBalancer(context.Background(), "example-cluster", stale, nil)
		recreateDone <- result{fresh, err}
	}()
	close(releaseDelete)

	if err := <-deleteDone; err != nil {
		t.Fatalf("EnsureLoadBalancerDeleted() error = %v", err)
	}
	res := <-recreateDone
	if res.fresh != nil || res.err != nil {
		t.Errorf("recreateLoadBalancer() = %+v, %v, want skipped", res.fresh, res.err)
	}
	if ensured := provider.ensuredServices(); len(ensured) != 0 {
		t.Errorf("EnsureLoadBalancer() called %d times for a deleted service", len(ensured))
	}
}

func TestUpdateLoadBalancerWithoutNodes(t *testing.T) {
	// The service controller calls UpdateLoadBalancer with zero hosts and expects the
	// backends to be synced, so an empty node list must not be rejected (or panic).
	// The wrapper clients have no credentials, so the first cloud call fails locally
	// without any network access; reaching it proves that the empty list was accepted.
	// The member sync and the skipped health check need an ELB API and are not covered
	// here; healthCheckNode is tested separately.
	authOpts := &config.AuthOptions{}
	basic := Basic{
		loadbalancerOpts:   &config.LoadBalancerOptions{},
		sharedELBClient:    &wrapper.SharedLoadBalanceClient{AuthOpts: authOpts},
		dedicatedELBClient: &wrapper.DedicatedLoadBalanceClient{AuthOpts: authOpts},
	}
	providers := map[string]interface {
		UpdateLoadBalancer(context.Context, string, *v1.Service, []*v1.Node) error
	}{
		"shared":    &SharedLoadBalancer{Basic: basic},
		"dedicated": &DedicatedLoadBalancer{Basic: basic},
	}
	for name, provider := range providers {
		t.Run(name, func(t *testing.T) {
			svc := newTestLBService("example-ns", "example-svc")
			svc.Spec.Ports = []v1.ServicePort{{Name: "example-port", Protocol: v1.ProtocolTCP, Port: 80}}
			svc.Spec.Selector = map[string]string{"app": "example"}
			for _, nodes := range [][]*v1.Node{nil, {}} {
				err := provider.UpdateLoadBalancer(context.Background(), "example-cluster", svc, nodes)
				if err == nil || !strings.Contains(err.Error(), "failed to build credentials") {
					t.Errorf("UpdateLoadBalancer(%#v) error = %v, want the error of the first cloud call", nodes, err)
				}
				if err != nil && strings.Contains(err.Error(), "no available nodes") {
					t.Errorf("UpdateLoadBalancer(%#v) rejected the empty node list: %v", nodes, err)
				}
			}
		})
	}
}

func TestHealthCheckNode(t *testing.T) {
	svc := newTestLBService("example-ns", "example-svc")
	node1 := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "example-node-1"}}
	node2 := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "example-node-2"}}
	for _, tt := range []struct {
		name   string
		nodes  []*v1.Node
		want   *v1.Node
		wantOK bool
	}{
		{name: "nil", nodes: nil},
		{name: "empty", nodes: []*v1.Node{}},
		{name: "nodes", nodes: []*v1.Node{node1, node2}, want: node1, wantOK: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := healthCheckNode(svc, tt.nodes)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("healthCheckNode() = %v, %v; want %v, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

// newTestNode returns a synthetic node.
func newTestNode(name string, modify func(*v1.Node)) v1.Node {
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if modify != nil {
		modify(&node)
	}
	return node
}

// newTestPod returns a synthetic ready pod on node with an address from 192.0.2.0/24.
func newTestPod(name, node string, modify func(*v1.Pod)) v1.Pod {
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec:       v1.PodSpec{NodeName: node},
		Status: v1.PodStatus{
			Phase:      v1.PodRunning,
			HostIP:     "192.0.2.1",
			PodIP:      "192.0.2.100",
			Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}},
		},
	}
	if modify != nil {
		modify(&pod)
	}
	return pod
}

func TestMemberPods(t *testing.T) {
	svc := newTestLBService(testNamespace, testName)
	node1 := newTestNode("example-node-1", nil)
	node2 := newTestNode("example-node-2", nil)
	nodes := []*v1.Node{&node1, &node2}

	pods := []v1.Pod{
		newTestPod("example-pod-on-node-1", "example-node-1", nil),
		newTestPod("example-pod-on-node-2", "example-node-2", nil),
		// Runs on a node the service controller does not pass, e.g. excluded from load
		// balancers or being deleted: skipped instead of failing the sync.
		newTestPod("example-pod-on-excluded-node", "example-node-excluded", nil),
		newTestPod("example-pod-not-ready", "example-node-1", func(p *v1.Pod) {
			p.Status.Conditions[0].Status = v1.ConditionFalse
		}),
		newTestPod("example-pod-unscheduled", "", func(p *v1.Pod) { p.Status.HostIP = "" }),
	}

	tests := []struct {
		name  string
		nodes []*v1.Node
		want  []string
	}{
		{name: "all nodes", nodes: nodes, want: []string{"example-pod-on-node-1@example-node-1", "example-pod-on-node-2@example-node-2"}},
		{name: "partial node list", nodes: nodes[1:], want: []string{"example-pod-on-node-2@example-node-2"}},
		{name: "no nodes", nodes: nil, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := []string{}
			for _, m := range memberPods(svc, pods, tt.nodes) {
				if m.node.Name != m.pod.Spec.NodeName {
					t.Errorf("pod %s paired with node %s, want %s", m.pod.Name, m.node.Name, m.pod.Spec.NodeName)
				}
				got = append(got, m.pod.Name+"@"+m.node.Name)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("memberPods() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLoadBalancerNodes(t *testing.T) {
	now := metav1.Now()
	nodes := []v1.Node{
		newTestNode("example-node-ready", nil),
		newTestNode("example-node-not-ready", func(n *v1.Node) {
			n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionFalse}}
		}),
		newTestNode("example-node-label-false", func(n *v1.Node) {
			n.Labels = map[string]string{v1.LabelNodeExcludeBalancers: "false"}
		}),
		newTestNode("example-node-excluded", func(n *v1.Node) {
			n.Labels = map[string]string{v1.LabelNodeExcludeBalancers: "true"}
		}),
		newTestNode("example-node-excluded-empty-value", func(n *v1.Node) {
			n.Labels = map[string]string{v1.LabelNodeExcludeBalancers: ""}
		}),
		newTestNode("example-node-to-be-deleted", func(n *v1.Node) {
			n.Spec.Taints = []v1.Taint{{Key: "ToBeDeletedByClusterAutoscaler", Effect: v1.TaintEffectNoSchedule}}
		}),
		newTestNode("example-node-deleting", func(n *v1.Node) { n.DeletionTimestamp = &now }),
	}

	got := []string{}
	for _, n := range loadBalancerNodes(nodes) {
		got = append(got, n.Name)
	}
	// Same result as the core service controller's stableNodeSetPredicates: NotReady
	// nodes stay, a label value that parses as false does not exclude.
	want := []string{"example-node-ready", "example-node-not-ready", "example-node-label-false"}
	if !slices.Equal(got, want) {
		t.Errorf("loadBalancerNodes() = %q, want %q", got, want)
	}
}

func TestReconcileUsesLoadBalancerNodes(t *testing.T) {
	kubeClient := newTestKubeClient(t, func(r *http.Request) (int, interface{}) {
		if req := r.Method + " " + r.URL.Path; req != testNodesReq {
			t.Errorf("unexpected request %s", req)
		}
		return http.StatusOK, &v1.NodeList{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
			Items: []v1.Node{
				newTestNode("example-node-1", nil),
				newTestNode("example-node-excluded", func(n *v1.Node) {
					n.Labels = map[string]string{v1.LabelNodeExcludeBalancers: "true"}
				}),
			},
		}
	})
	lb := &fakeLoadBalancerReconciler{}

	reconcileServiceLoadBalancer(context.Background(), lb, kubeClient, "example-cluster",
		newTestReconcileService(testUID, "1", false), false)

	got := []string{}
	for _, n := range lb.nodes {
		got = append(got, n.Name)
	}
	if !slices.Equal(got, []string{"example-node-1"}) {
		t.Errorf("UpdateLoadBalancer() nodes = %q, want [example-node-1]", got)
	}
}

func TestBasicEventTypes(t *testing.T) {
	recorder := record.NewFakeRecorder(10)
	b := Basic{eventRecorder: recorder}
	svc := newTestLBService(testNamespace, testName)

	b.sendEvent("UpdateLoadBalancer", "example progress", svc)
	b.sendWarningEvent("UpdateLoadBalancerFailed", "example failure", svc)

	want := []string{
		v1.EventTypeNormal + " UpdateLoadBalancer example progress",
		v1.EventTypeWarning + " UpdateLoadBalancerFailed example failure",
	}
	for _, w := range want {
		select {
		case got := <-recorder.Events:
			if got != w {
				t.Errorf("event = %q, want %q", got, w)
			}
		default:
			t.Fatalf("missing event %q", w)
		}
	}
}

func TestUpdateLoadBalancerWithoutSelector(t *testing.T) {
	// The providers have no cloud clients: the check must reject the Service before any
	// cloud call (which would panic on the nil clients) and before the member sync.
	basic := Basic{loadbalancerOpts: &config.LoadBalancerOptions{}}
	providers := map[string]interface {
		UpdateLoadBalancer(context.Context, string, *v1.Service, []*v1.Node) error
	}{
		"shared":    &SharedLoadBalancer{Basic: basic},
		"dedicated": &DedicatedLoadBalancer{Basic: basic},
	}
	node := newTestNode("example-node-1", nil)
	for name, provider := range providers {
		t.Run(name, func(t *testing.T) {
			svc := newTestLBService(testNamespace, testName)
			svc.Spec.Ports = []v1.ServicePort{{Name: "example-port", Protocol: v1.ProtocolTCP, Port: 80}}
			wantErr := validateServiceSelector(svc)
			if wantErr == nil {
				t.Fatal("validateServiceSelector() accepted a Service without selector")
			}

			err := provider.UpdateLoadBalancer(context.Background(), "example-cluster", svc, []*v1.Node{&node})
			if err == nil || err.Error() != wantErr.Error() {
				t.Errorf("UpdateLoadBalancer() error = %v, want %v (as EnsureLoadBalancer)", err, wantErr)
			}
			if ensureErr := ensureLoadBalancerValidation(svc, []*v1.Node{&node}); ensureErr == nil || ensureErr.Error() != wantErr.Error() {
				t.Errorf("ensureLoadBalancerValidation() error = %v, want %v", ensureErr, wantErr)
			}
		})
	}
}

func TestListPodsBySelectorRejectsEmptySelector(t *testing.T) {
	b := Basic{kubeClient: newTestKubeClient(t, func(r *http.Request) (int, interface{}) {
		t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
		return http.StatusOK, &v1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}}
	})}
	for _, selector := range []map[string]string{nil, {}} {
		if _, err := b.listPodsBySelector(context.Background(), testNamespace, selector); err == nil {
			t.Errorf("listPodsBySelector(%#v) listed pods, want an error", selector)
		}
	}
}

func TestReconcileUpdatesBackendsOnlyForServiceControllerServices(t *testing.T) {
	tests := []struct {
		name    string
		service *v1.Service
		want    bool
	}{
		// The service controller creates the pools and health monitors of Services
		// without a class; the listener only syncs their members.
		{name: "without class", service: newTestReconcileService(testUID, "1", false), want: true},
		{name: "with our class", service: withTestLBClass(newTestReconcileService(testUID, "1", false)), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kubeClient := newTestKubeClient(t, func(*http.Request) (int, interface{}) {
				return http.StatusOK, &v1.NodeList{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
					Items:    []v1.Node{newTestNode("example-node-1", nil)},
				}
			})
			lb := &fakeLoadBalancerReconciler{}
			reconcileServiceLoadBalancer(context.Background(), lb, kubeClient, "example-cluster", tt.service, false)
			if !slices.Contains(lb.calls, "UpdateLoadBalancer") {
				t.Fatalf("calls = %q, want UpdateLoadBalancer", lb.calls)
			}
			if lb.updateBackendsOnly != tt.want {
				t.Errorf("UpdateLoadBalancer() backendsOnly(ctx) = %v, want %v", lb.updateBackendsOnly, tt.want)
			}
		})
	}
}

func TestBackendsOnlyContext(t *testing.T) {
	ctx := context.Background()
	if backendsOnly(ctx) {
		t.Error("backendsOnly(context.Background()) = true, want false")
	}
	if !backendsOnly(withBackendsOnly(ctx)) {
		t.Error("backendsOnly(withBackendsOnly(ctx)) = false, want true")
	}
}

// fakeTestPool is the pool type of the updatePortBackends tests.
type fakeTestPool struct{ id string }

func TestUpdatePortBackends(t *testing.T) {
	svc := newTestLBService(testNamespace, testName)
	node := newTestNode("example-node-1", nil)
	nodes := []*v1.Node{&node}
	poolNotFound := status.Error(codes.NotFound, "example: not found pool matched ListenerId")
	otherErr := errors.New("example: internal error")

	tests := []struct {
		name         string
		backendsOnly bool
		getPoolErr   error
		nodes        []*v1.Node
		want         []string
		wantErr      error
	}{
		{
			name:  "existing pool",
			nodes: nodes,
			want:  []string{"getPool", "syncMembers existing", "ensureHealthCheck existing example-node-1"},
		},
		{
			name: "missing pool is created", getPoolErr: poolNotFound, nodes: nodes,
			want: []string{"getPool", "createPool", "syncMembers created", "ensureHealthCheck created example-node-1"},
		},
		{
			name: "no nodes skip the health check", nodes: nil,
			want: []string{"getPool", "syncMembers existing"},
		},
		{
			name: "pool lookup error", getPoolErr: otherErr, nodes: nodes,
			want: []string{"getPool"}, wantErr: otherErr,
		},
		{
			name: "backends only: existing pool syncs members, no health check", backendsOnly: true, nodes: nodes,
			want: []string{"getPool", "syncMembers existing"},
		},
		{
			// The service controller creates the pool; the NotFound error makes the
			// listener leave it to the service controller.
			name: "backends only: missing pool is not created", backendsOnly: true, getPoolErr: poolNotFound, nodes: nodes,
			want: []string{"getPool"}, wantErr: poolNotFound,
		},
		{
			name: "backends only: pool lookup error", backendsOnly: true, getPoolErr: otherErr, nodes: nodes,
			want: []string{"getPool"}, wantErr: otherErr,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := []string{}
			steps := portBackendSteps[*fakeTestPool]{
				getPool: func() (*fakeTestPool, error) {
					calls = append(calls, "getPool")
					if tt.getPoolErr != nil {
						return nil, tt.getPoolErr
					}
					return &fakeTestPool{id: "existing"}, nil
				},
				createPool: func() (*fakeTestPool, error) {
					calls = append(calls, "createPool")
					return &fakeTestPool{id: "created"}, nil
				},
				syncMembers: func(pool *fakeTestPool) error {
					calls = append(calls, "syncMembers "+pool.id)
					return nil
				},
				ensureHealthCheck: func(pool *fakeTestPool, node *v1.Node) error {
					calls = append(calls, "ensureHealthCheck "+pool.id+" "+node.Name)
					return nil
				},
			}
			ctx := context.Background()
			if tt.backendsOnly {
				ctx = withBackendsOnly(ctx)
			}

			err := updatePortBackends(ctx, svc, tt.nodes, steps)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("updatePortBackends() error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == poolNotFound && !common.IsNotFound(err) {
				t.Errorf("updatePortBackends() error %v is not NotFound, the listener would not leave it to the service controller", err)
			}
			if !slices.Equal(calls, tt.want) {
				t.Errorf("calls = %q, want %q", calls, tt.want)
			}
		})
	}
}

func TestNATUpdateLoadBalancerBackendsOnly(t *testing.T) {
	// The NAT provider has no cloud config here: in backends-only mode it must return
	// before building its NAT client or touching any DNAT rule.
	nat := &NATCloud{}
	svc := newTestLBService(testNamespace, testName)
	if err := nat.UpdateLoadBalancer(withBackendsOnly(context.Background()), "example-cluster", svc, nil); err != nil {
		t.Errorf("UpdateLoadBalancer() in backends-only mode error = %v, want nil", err)
	}
}
