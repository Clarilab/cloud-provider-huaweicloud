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
	"fmt"
	"slices"
	"testing"

	elbv2model "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v2/model"
	elbv3model "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v3/model"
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
