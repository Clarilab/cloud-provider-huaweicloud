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
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/config"
)

// testLBStatus uses an address from the documentation range 192.0.2.0/24.
var testLBStatus = &v1.LoadBalancerStatus{Ingress: []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}}

// fakeLoadBalancerReconciler records the load balancer operations called by
// reconcileServiceLoadBalancer.
type fakeLoadBalancerReconciler struct {
	updateErr error
	deleteErr error

	calls   []string
	nodes   []*v1.Node  // passed to UpdateLoadBalancer
	ensured *v1.Service // passed to EnsureLoadBalancer
	deleted *v1.Service // passed to EnsureLoadBalancerDeleted
	patched *v1.Service // passed to updateService
}

func (f *fakeLoadBalancerReconciler) isSupportedSvc(*v1.Service) bool { return true }

func (f *fakeLoadBalancerReconciler) GetLoadBalancer(context.Context, string, *v1.Service) (*v1.LoadBalancerStatus, bool, error) {
	f.calls = append(f.calls, "GetLoadBalancer")
	return testLBStatus, true, nil
}

func (f *fakeLoadBalancerReconciler) EnsureLoadBalancer(_ context.Context, _ string, service *v1.Service, _ []*v1.Node) (*v1.LoadBalancerStatus, error) {
	f.calls = append(f.calls, "EnsureLoadBalancer")
	f.ensured = service
	return testLBStatus, nil
}

func (f *fakeLoadBalancerReconciler) UpdateLoadBalancer(_ context.Context, _ string, _ *v1.Service, nodes []*v1.Node) error {
	f.calls = append(f.calls, "UpdateLoadBalancer")
	f.nodes = nodes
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

func (f *fakeLoadBalancerReconciler) updateService(service *v1.Service, lbStatus *v1.LoadBalancerStatus) {
	f.calls = append(f.calls, "updateService")
	f.patched = service
	if lbStatus != testLBStatus {
		panic("updateService() called with an unexpected status")
	}
}

func TestReconcileServiceLoadBalancer(t *testing.T) {
	const (
		namespace = "example-ns"
		name      = "example-svc"
		uid       = types.UID("00000000-0000-4000-8000-000000000001")
		otherUID  = types.UID("00000000-0000-4000-8000-000000000002")
		nodesReq  = "GET /api/v1/nodes"
		svcReq    = "GET /api/v1/namespaces/" + namespace + "/services/" + name
	)
	newService := func(uid types.UID, resourceVersion string, deleting bool) *v1.Service {
		svc := newTestLBService(namespace, name)
		svc.UID, svc.ResourceVersion = uid, resourceVersion
		if deleting {
			now := metav1.Now()
			svc.DeletionTimestamp = &now
		}
		return svc
	}
	// The reconciled object is a snapshot at resourceVersion 1, the API server has 2.
	stale := newService(uid, "1", false)
	fresh := func() (int, interface{}) { return serviceResponse(newService(uid, "2", false)) }

	lbNotFound := status.Error(codes.NotFound, "example: load balancer not found")
	noListener := errors.New("error, can not find a listener matching example-port")
	updateOnly := []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer"}
	recreated := []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer", "EnsureLoadBalancer", "updateService"}

	tests := []struct {
		name         string
		service      *v1.Service
		isDelete     bool
		updateErr    error
		deleteErr    error
		freshService func() (int, interface{})
		nodesErr     *apierrors.StatusError
		wantCalls    []string
	}{
		{
			name:      "update",
			service:   stale,
			wantCalls: []string{"sendEvent UpdateLoadBalancer", "UpdateLoadBalancer", "GetLoadBalancer", "updateService"},
		},
		{
			name:      "service being deleted is skipped",
			service:   newService(uid, "1", true),
			wantCalls: []string{},
		},
		{
			name:      "delete",
			service:   stale,
			isDelete:  true,
			wantCalls: []string{"EnsureLoadBalancerDeleted"},
		},
		{
			name:      "failed delete sends an event",
			service:   stale,
			isDelete:  true,
			deleteErr: errors.New("example delete failure"),
			wantCalls: []string{"EnsureLoadBalancerDeleted", "sendEvent DeleteLoadBalancer"},
		},
		{
			name:      "other update error does not recreate",
			service:   stale,
			updateErr: errors.New("example update failure"),
			wantCalls: updateOnly,
		},
		{
			name:         "missing load balancer is recreated for the fresh service",
			service:      stale,
			updateErr:    lbNotFound,
			freshService: fresh,
			wantCalls:    recreated,
		},
		{
			name:         "missing listener is recreated for the fresh service",
			service:      stale,
			updateErr:    noListener,
			freshService: fresh,
			wantCalls:    recreated,
		},
		{
			name:      "deleted service is not recreated",
			service:   stale,
			updateErr: lbNotFound,
			freshService: func() (int, interface{}) {
				return statusResponse(apierrors.NewNotFound(v1.Resource("services"), name))
			},
			wantCalls: updateOnly,
		},
		{
			name:      "deleted service without listener is not recreated",
			service:   stale,
			updateErr: noListener,
			freshService: func() (int, interface{}) {
				return statusResponse(apierrors.NewNotFound(v1.Resource("services"), name))
			},
			wantCalls: updateOnly,
		},
		{
			name:         "service being deleted is not recreated",
			service:      stale,
			updateErr:    lbNotFound,
			freshService: func() (int, interface{}) { return serviceResponse(newService(uid, "2", true)) },
			wantCalls:    updateOnly,
		},
		{
			name:         "recreated service is not recreated for the old one",
			service:      stale,
			updateErr:    lbNotFound,
			freshService: func() (int, interface{}) { return serviceResponse(newService(otherUID, "3", false)) },
			wantCalls:    updateOnly,
		},
		{
			// client-go returns an empty list on errors, which must not be applied.
			name:      "node list error does not update",
			service:   stale,
			nodesErr:  apierrors.NewInternalError(errors.New("example internal error")),
			wantCalls: []string{"sendEvent UpdateLoadBalancerFailed"},
		},
		{
			name:      "service read error does not recreate",
			service:   stale,
			updateErr: lbNotFound,
			freshService: func() (int, interface{}) {
				return statusResponse(apierrors.NewInternalError(errors.New("example internal error")))
			},
			wantCalls: updateOnly,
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
				case req == nodesReq && tt.nodesErr != nil:
					return statusResponse(tt.nodesErr)
				case req == nodesReq:
					return http.StatusOK, &v1.NodeList{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
						Items:    []v1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "example-node-1"}}},
					}
				case req == svcReq && tt.freshService != nil:
					return tt.freshService()
				}
				t.Errorf("unexpected request %s", req)
				return statusResponse(apierrors.NewNotFound(v1.Resource("unexpected"), r.URL.Path))
			})
			lb := &fakeLoadBalancerReconciler{updateErr: tt.updateErr, deleteErr: tt.deleteErr}

			reconcileServiceLoadBalancer(context.Background(), lb, kubeClient, "example-cluster", tt.service, tt.isDelete)

			if strings.Join(lb.calls, ", ") != strings.Join(tt.wantCalls, ", ") {
				t.Errorf("calls = %q, want %q", lb.calls, tt.wantCalls)
			}
			wantRequests := []string{}
			if slices.Contains(tt.wantCalls, "UpdateLoadBalancer") || tt.nodesErr != nil {
				wantRequests = append(wantRequests, nodesReq)
			}
			if tt.freshService != nil {
				wantRequests = append(wantRequests, svcReq)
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
			if tt.isDelete && lb.deleted != tt.service {
				t.Errorf("EnsureLoadBalancerDeleted() got %p, want the reconciled service %p", lb.deleted, tt.service)
			}
			switch {
			case slices.Contains(tt.wantCalls, "EnsureLoadBalancer"):
				// The load balancer must be recreated from the fresh object, not the stale one.
				if lb.ensured == nil || lb.ensured.ResourceVersion != "2" || lb.ensured.UID != uid {
					t.Errorf("EnsureLoadBalancer() got %+v, want the fresh service (resourceVersion 2)", lb.ensured)
				}
				if lb.patched != lb.ensured {
					t.Errorf("updateService() got %p, want the fresh service %p", lb.patched, lb.ensured)
				}
			case slices.Contains(tt.wantCalls, "updateService"):
				if lb.patched != tt.service {
					t.Errorf("updateService() got %p, want the reconciled service %p", lb.patched, tt.service)
				}
			}
		})
	}
}

func TestUpdateLoadBalancerWithoutNodes(t *testing.T) {
	// The providers have no cloud clients: the guard must reject the empty node list
	// before any cloud call (which would panic on the nil clients) and before nodes[0].
	basic := Basic{loadbalancerOpts: &config.LoadBalancerOptions{}}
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
			for _, nodes := range [][]*v1.Node{nil, {}} {
				err := provider.UpdateLoadBalancer(context.Background(), "example-cluster", svc, nodes)
				if err == nil || !strings.Contains(err.Error(), "no available nodes") {
					t.Errorf("UpdateLoadBalancer(%#v) error = %v, want a no available nodes error", nodes, err)
				}
			}
		})
	}
}
