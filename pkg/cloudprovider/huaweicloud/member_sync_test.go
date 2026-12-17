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
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	elbv2model "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v2/model"
	elbv3model "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v3/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
)

// Synthetic member addresses (192.0.2.0/24) and ports.
const (
	testMemberX = "192.0.2.11"
	testMemberY = "192.0.2.12"
	testMemberZ = "192.0.2.13"
	testPort    = int32(30080)
)

// memberAdapter makes the member tests run for the members of both providers.
type memberAdapter[M any] struct {
	newMember func(id, address string, port int32) M
	id        func(M) string
	key       func(M) string
	pop       func(members []M, address string, port int32) []M
}

func sharedMemberAdapter() memberAdapter[elbv2model.MemberResp] {
	return memberAdapter[elbv2model.MemberResp]{
		newMember: func(id, address string, port int32) elbv2model.MemberResp {
			return elbv2model.MemberResp{Id: id, Address: address, ProtocolPort: port}
		},
		id:  func(m elbv2model.MemberResp) string { return m.Id },
		key: func(m elbv2model.MemberResp) string { return memberKey(m.Address, m.ProtocolPort) },
		pop: popMember,
	}
}

func dedicatedMemberAdapter() memberAdapter[elbv3model.Member] {
	return memberAdapter[elbv3model.Member]{
		newMember: func(id, address string, port int32) elbv3model.Member {
			return elbv3model.Member{Id: id, Address: address, ProtocolPort: port}
		},
		id:  func(m elbv3model.Member) string { return m.Id },
		key: func(m elbv3model.Member) string { return memberKey(m.Address, m.ProtocolPort) },
		pop: (&DedicatedLoadBalancer{}).popMember,
	}
}

func (a memberAdapter[M]) ids(members []M) []string {
	ids := []string{}
	for _, m := range members {
		ids = append(ids, a.id(m))
	}
	slices.Sort(ids)
	return ids
}

func TestPopMember(t *testing.T) {
	t.Run("shared", func(t *testing.T) { testPopMember(t, sharedMemberAdapter()) })
	t.Run("dedicated", func(t *testing.T) { testPopMember(t, dedicatedMemberAdapter()) })
}

func testPopMember[M any](t *testing.T, a memberAdapter[M]) {
	tests := []struct {
		name    string
		members []M
		// wantRemaining are the IDs left, wantOneOf the IDs of which exactly one is left.
		wantRemaining []string
		wantOneOf     []string
	}{
		{
			// Panicked with "index out of range" before: the second copy was matched
			// again after the slice had shrunk.
			name: "duplicate keeps one copy",
			members: []M{
				a.newMember("x1", testMemberX, testPort),
				a.newMember("y", testMemberY, testPort),
				a.newMember("x2", testMemberX, testPort),
			},
			wantRemaining: []string{"y"},
			wantOneOf:     []string{"x1", "x2"},
		},
		{name: "single member", members: []M{a.newMember("x1", testMemberX, testPort)}, wantRemaining: []string{}},
		{name: "other port", members: []M{a.newMember("x1", testMemberX, testPort+1)}, wantRemaining: []string{"x1"}},
		{name: "empty", members: []M{}, wantRemaining: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := a.ids(a.pop(tt.members, testMemberX, testPort))

			want := slices.Clone(tt.wantRemaining)
			kept := 0
			for _, id := range tt.wantOneOf {
				if slices.Contains(got, id) {
					kept++
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if kept != min(len(tt.wantOneOf), 1) || !slices.Equal(got, want) {
				t.Errorf("popMember() left %q, want %q plus exactly one of %q", got, tt.wantRemaining, tt.wantOneOf)
			}
		})
	}
}

func TestSyncPoolMembers(t *testing.T) {
	t.Run("shared", func(t *testing.T) { testSyncPoolMembers(t, sharedMemberAdapter()) })
	t.Run("dedicated", func(t *testing.T) { testSyncPoolMembers(t, dedicatedMemberAdapter()) })
}

func testSyncPoolMembers[M any](t *testing.T, a memberAdapter[M]) {
	node := newTestNode("example-node-1", nil)
	desiredMemberOf := func(pod, address string) desiredMember {
		return desiredMember{pod: newTestPod(pod, node.Name, nil), node: &node, address: address, port: testPort}
	}

	tests := []struct {
		name     string
		existing []M
		desired  []desiredMember
		// wantAdded are the added addresses, wantRemoved the removed IDs; of
		// wantRemovedOneOf exactly one is removed.
		wantAdded        []string
		wantRemoved      []string
		wantRemovedOneOf []string
	}{
		{
			// Two pods on the same node need the same node-IP member X; the pool has two
			// copies of X, an obsolete Y and lacks Z.
			name: "duplicate existing member: one copy kept, the other deleted",
			existing: []M{
				a.newMember("x1", testMemberX, testPort),
				a.newMember("y", testMemberY, testPort),
				a.newMember("x2", testMemberX, testPort),
			},
			desired: []desiredMember{
				desiredMemberOf("example-pod-1", testMemberX),
				desiredMemberOf("example-pod-2", testMemberX),
				desiredMemberOf("example-pod-3", testMemberZ),
			},
			wantAdded:        []string{testMemberZ},
			wantRemoved:      []string{"y"},
			wantRemovedOneOf: []string{"x1", "x2"},
		},
		{
			name:     "member needed by several pods is added once",
			existing: []M{},
			desired: []desiredMember{
				desiredMemberOf("example-pod-1", testMemberX),
				desiredMemberOf("example-pod-2", testMemberX),
			},
			wantAdded:   []string{testMemberX},
			wantRemoved: []string{},
		},
		{
			name:        "in sync",
			existing:    []M{a.newMember("x1", testMemberX, testPort)},
			desired:     []desiredMember{desiredMemberOf("example-pod-1", testMemberX)},
			wantAdded:   []string{},
			wantRemoved: []string{},
		},
		{
			name:        "no desired members",
			existing:    []M{a.newMember("x1", testMemberX, testPort), a.newMember("y", testMemberY, testPort)},
			wantAdded:   []string{},
			wantRemoved: []string{"x1", "y"},
		},
		{name: "empty", existing: []M{}, wantAdded: []string{}, wantRemoved: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			added, removed := []string{}, []M{}
			err := syncPoolMembers(tt.existing, tt.desired, poolMemberOps[M]{
				key:      a.key,
				describe: func(m M) string { return fmt.Sprintf("id: %s", a.id(m)) },
				pop:      a.pop,
				add: func(m desiredMember) error {
					added = append(added, m.address)
					return nil
				},
				remove: func(m M) error {
					removed = append(removed, m)
					return nil
				},
			})
			if err != nil {
				t.Fatalf("syncPoolMembers() error = %v", err)
			}
			if !slices.Equal(added, tt.wantAdded) {
				t.Errorf("added %q, want %q", added, tt.wantAdded)
			}

			got := a.ids(removed)
			want := slices.Clone(tt.wantRemoved)
			n := 0
			for _, id := range tt.wantRemovedOneOf {
				if slices.Contains(got, id) {
					n++
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if n != min(len(tt.wantRemovedOneOf), 1) || !slices.Equal(got, want) {
				t.Errorf("removed %q, want %q plus exactly one of %q", got, tt.wantRemoved, tt.wantRemovedOneOf)
			}
		})
	}
}

func TestSyncPoolMembersContinuesAfterFailures(t *testing.T) {
	t.Run("shared", func(t *testing.T) { testSyncPoolMembersContinuesAfterFailures(t, sharedMemberAdapter()) })
	t.Run("dedicated", func(t *testing.T) { testSyncPoolMembersContinuesAfterFailures(t, dedicatedMemberAdapter()) })
}

func testSyncPoolMembersContinuesAfterFailures[M any](t *testing.T, a memberAdapter[M]) {
	node := newTestNode("example-node-1", nil)
	desiredMemberOf := func(pod, address string) desiredMember {
		return desiredMember{pod: newTestPod(pod, node.Name, nil), node: &node, address: address, port: testPort}
	}
	// HTTP 409 from the ELB API, e.g. the other pod just added the member or the load
	// balancer is immutable (PENDING_UPDATE).
	conflict := errors.New("example: 409 conflict")
	notActive := loadBalancerNotActiveError("adding member "+testMemberX, "PENDING_UPDATE", errors.New("example: timed out"))

	tests := []struct {
		name string
		// failAdd / failRemove map an address / member ID to the error of its operation.
		failAdd     map[string]error
		failRemove  map[string]error
		wantCalls   []string
		wantErrs    []error
		wantNoError bool
	}{
		{
			name:        "no failure",
			wantCalls:   []string{"add " + testMemberX, "add " + testMemberZ, "remove y1", "remove y2"},
			wantNoError: true,
		},
		{
			name:      "failed add: the other add and the deletes still happen",
			failAdd:   map[string]error{testMemberX: conflict},
			wantCalls: []string{"add " + testMemberX, "add " + testMemberZ, "remove y1", "remove y2"},
			wantErrs:  []error{conflict},
		},
		{
			name:       "failed delete: the remaining delete still happens",
			failRemove: map[string]error{"y1": conflict},
			wantCalls:  []string{"add " + testMemberX, "add " + testMemberZ, "remove y1", "remove y2"},
			wantErrs:   []error{conflict},
		},
		{
			name:       "several failures are all returned",
			failAdd:    map[string]error{testMemberZ: conflict},
			failRemove: map[string]error{"y2": errors.New("example: 400 bad request")},
			wantCalls:  []string{"add " + testMemberX, "add " + testMemberZ, "remove y1", "remove y2"},
			wantErrs:   []error{conflict},
		},
		{
			// Each further operation would wait for the load balancer again.
			name:      "load balancer not ACTIVE: the remaining operations are skipped",
			failAdd:   map[string]error{testMemberX: notActive},
			wantCalls: []string{"add " + testMemberX},
			wantErrs:  []error{errLoadBalancerNotActive},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			existing := []M{a.newMember("y1", testMemberY, testPort), a.newMember("y2", testMemberY, testPort+1)}
			desired := []desiredMember{desiredMemberOf("example-pod-1", testMemberX), desiredMemberOf("example-pod-2", testMemberZ)}
			calls := []string{}
			err := syncPoolMembers(existing, desired, poolMemberOps[M]{
				key:      a.key,
				describe: func(m M) string { return fmt.Sprintf("id: %s", a.id(m)) },
				pop:      a.pop,
				add: func(m desiredMember) error {
					calls = append(calls, "add "+m.address)
					return tt.failAdd[m.address]
				},
				remove: func(m M) error {
					calls = append(calls, "remove "+a.id(m))
					return tt.failRemove[a.id(m)]
				},
			})

			slices.Sort(calls[min(len(calls), 2):]) // the order of the deletes is not defined
			if !slices.Equal(calls, tt.wantCalls) {
				t.Errorf("calls = %q, want %q", calls, tt.wantCalls)
			}
			if tt.wantNoError {
				if err != nil {
					t.Errorf("syncPoolMembers() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatal("syncPoolMembers() error = nil, want the failures (the service controller must retry)")
			}
			for _, want := range tt.wantErrs {
				if !errors.Is(err, want) {
					t.Errorf("syncPoolMembers() error = %v, want it to include %v", err, want)
				}
			}
			for _, failure := range tt.failRemove {
				if !errors.Is(err, failure) {
					t.Errorf("syncPoolMembers() error = %v, want it to include %v", err, failure)
				}
			}
		})
	}
}

func TestForEachServicePort(t *testing.T) {
	ports := []v1.ServicePort{{Name: "example-a", Port: 80}, {Name: "example-b", Port: 443}, {Name: "example-c", Port: 8080}}
	noListener := status.Errorf(codes.Unavailable, "error, can not find a listener matching TCP:80")
	memberErr := errors.New("example: 409 conflict")
	notActive := loadBalancerNotActiveError("deleting member "+testMemberX, "", errors.New("example: get failed"))

	tests := []struct {
		name      string
		fail      map[string]error
		wantPorts []string
		wantErrs  []error
	}{
		{name: "no failure", wantPorts: []string{"example-a", "example-b", "example-c"}},
		{
			name:      "failed ports do not stop the others",
			fail:      map[string]error{"example-a": noListener, "example-b": memberErr},
			wantPorts: []string{"example-a", "example-b", "example-c"},
			wantErrs:  []error{noListener, memberErr},
		},
		{
			name:      "load balancer not ACTIVE stops the remaining ports",
			fail:      map[string]error{"example-b": notActive},
			wantPorts: []string{"example-a", "example-b"},
			wantErrs:  []error{errLoadBalancerNotActive},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := []string{}
			err := forEachServicePort(ports, func(port v1.ServicePort) error {
				got = append(got, port.Name)
				return tt.fail[port.Name]
			})
			if !slices.Equal(got, tt.wantPorts) {
				t.Errorf("updated ports = %q, want %q", got, tt.wantPorts)
			}
			if (err != nil) != (len(tt.wantErrs) > 0) {
				t.Fatalf("forEachServicePort() error = %v, want errors %v", err, tt.wantErrs)
			}
			for _, want := range tt.wantErrs {
				if !errors.Is(err, want) {
					t.Errorf("forEachServicePort() error = %v, want it to include %v", err, want)
				}
			}
			// The listener reconcile recognises a missing listener by its message.
			if tt.fail["example-a"] == noListener && !strings.Contains(err.Error(), "can not find a listener matching") {
				t.Errorf("forEachServicePort() error %q lost the missing listener message", err)
			}
		})
	}
}

func TestLoadBalancerNotActiveError(t *testing.T) {
	cause := errors.New("example: get failed")
	// The status is empty if the load balancer could not be read (WaitStatusActive returned
	// nil, which used to panic in the error message).
	err := loadBalancerNotActiveError("adding member "+testMemberX, "", cause)
	if !errors.Is(err, errLoadBalancerNotActive) {
		t.Errorf("error %v does not wrap errLoadBalancerNotActive", err)
	}
	for _, want := range []string{"adding member " + testMemberX, `provisioning status ""`, cause.Error()} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if sharedProvisioningStatus(nil) != "" || dedicatedProvisioningStatus(nil) != "" {
		t.Error("provisioning status of a nil load balancer is not empty")
	}
}
