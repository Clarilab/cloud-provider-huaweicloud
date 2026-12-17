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
	"slices"
	"testing"

	ecsmodel "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/ecs/v2/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

const (
	testInstanceID       = "00000000-0000-0000-0000-000000000001"
	testOtherInstanceID  = "00000000-0000-0000-0000-000000000002"
	testSecurityGroupID  = "00000000-0000-0000-0000-000000000010"
	testNodeProviderID   = "huaweicloud:///" + testInstanceID
	testNodeName         = "example-node-1"
	testNodePrivateIPECS = testOtherInstanceID // the ECS GetByNodeName finds, e.g. by a reused IP
)

// fakeSecurityGroupECS records the calls of the security group listener. getErr is
// returned by Get, byNameErr by GetByNodeName.
type fakeSecurityGroupECS struct {
	getErr    error
	byNameErr error
	calls     []string
}

func (f *fakeSecurityGroupECS) Get(id string) (*ecsmodel.ServerDetail, error) {
	f.calls = append(f.calls, "Get "+id)
	if f.getErr != nil {
		return nil, f.getErr
	}
	return &ecsmodel.ServerDetail{Id: id}, nil
}

func (f *fakeSecurityGroupECS) GetByNodeName(name string) (*ecsmodel.ServerDetail, error) {
	f.calls = append(f.calls, "GetByNodeName "+name)
	if f.byNameErr != nil {
		return nil, f.byNameErr
	}
	return &ecsmodel.ServerDetail{Id: testNodePrivateIPECS}, nil
}

func (f *fakeSecurityGroupECS) AssociateSecurityGroup(instanceID, securityGroupID string) error {
	f.calls = append(f.calls, "Associate "+instanceID+" "+securityGroupID)
	return nil
}

func (f *fakeSecurityGroupECS) DisassociateSecurityGroup(instanceID, securityGroupID string) error {
	f.calls = append(f.calls, "Disassociate "+instanceID+" "+securityGroupID)
	return nil
}

func newTestSGNode(providerID string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: testNodeName},
		Spec:       v1.NodeSpec{ProviderID: providerID},
	}
}

func TestSecurityGroupListenerNodeEvents(t *testing.T) {
	notFound := status.Error(codes.NotFound, "example: instance has been deleted")
	withProviderID := newTestSGNode(testNodeProviderID)
	withoutProviderID := newTestSGNode("")

	tests := []struct {
		name      string
		delete    bool
		obj       interface{}
		getErr    error
		byNameErr error
		want      []string
	}{
		{
			name: "add resolves the ECS by provider ID",
			obj:  withProviderID,
			want: []string{"Get " + testInstanceID, "Associate " + testInstanceID + " " + testSecurityGroupID},
		},
		{
			name: "add falls back to the node name without provider ID",
			obj:  withoutProviderID,
			want: []string{"GetByNodeName " + testNodeName, "Associate " + testNodePrivateIPECS + " " + testSecurityGroupID},
		},
		{
			name:   "add of a deleted ECS does nothing",
			obj:    withProviderID,
			getErr: notFound,
			want:   []string{"Get " + testInstanceID},
		},
		{
			name:   "delete resolves the ECS by provider ID",
			delete: true,
			obj:    withProviderID,
			want:   []string{"Get " + testInstanceID, "Disassociate " + testInstanceID + " " + testSecurityGroupID},
		},
		{
			name:   "delete unwraps tombstones",
			delete: true,
			obj:    cache.DeletedFinalStateUnknown{Key: testNodeName, Obj: withProviderID},
			want:   []string{"Get " + testInstanceID, "Disassociate " + testInstanceID + " " + testSecurityGroupID},
		},
		{
			// Must not fall back to the name/IP lookup, which may find another VM.
			name:   "delete of a deleted ECS has nothing to disassociate",
			delete: true,
			obj:    withProviderID,
			getErr: notFound,
			want:   []string{"Get " + testInstanceID},
		},
		{
			name:   "delete with another lookup error does not disassociate",
			delete: true,
			obj:    withProviderID,
			getErr: errors.New("example: internal error"),
			want:   []string{"Get " + testInstanceID},
		},
		{
			name:   "delete falls back to the node name without provider ID",
			delete: true,
			obj:    withoutProviderID,
			want:   []string{"GetByNodeName " + testNodeName, "Disassociate " + testNodePrivateIPECS + " " + testSecurityGroupID},
		},
		{
			name:      "delete without provider ID of a missing ECS does nothing",
			delete:    true,
			obj:       withoutProviderID,
			byNameErr: notFound,
			want:      []string{"GetByNodeName " + testNodeName},
		},
		{
			name:   "delete with a malformed provider ID does nothing",
			delete: true,
			obj:    newTestSGNode("example://not-huaweicloud/" + testInstanceID),
			want:   []string{},
		},
		{name: "delete of a tombstone without object", delete: true, obj: cache.DeletedFinalStateUnknown{Key: testNodeName}, want: []string{}},
		{name: "delete of a typed nil node", delete: true, obj: (*v1.Node)(nil), want: []string{}},
		{name: "delete of nil", delete: true, obj: nil, want: []string{}},
		{name: "add of an unrelated object", obj: &v1.Pod{}, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ecs := &fakeSecurityGroupECS{getErr: tt.getErr, byNameErr: tt.byNameErr, calls: []string{}}
			s := &SecurityGroupListener{ecsClient: ecs, securityGroupID: testSecurityGroupID}
			if tt.delete {
				s.onNodeDelete(tt.obj)
			} else {
				s.onNodeAdd(tt.obj)
			}
			if !slices.Equal(ecs.calls, tt.want) {
				t.Errorf("ECS calls = %q, want %q", ecs.calls, tt.want)
			}
		})
	}
}

func TestNodeFromObj(t *testing.T) {
	node := newTestSGNode(testNodeProviderID)
	tests := []struct {
		name string
		obj  interface{}
		want *v1.Node
	}{
		{name: "node", obj: node, want: node},
		{name: "tombstone wrapping a node", obj: cache.DeletedFinalStateUnknown{Key: testNodeName, Obj: node}, want: node},
		{name: "tombstone wrapping another object", obj: cache.DeletedFinalStateUnknown{Key: testNodeName, Obj: &v1.Pod{}}},
		{name: "tombstone wrapping nil", obj: cache.DeletedFinalStateUnknown{Key: testNodeName}},
		{name: "tombstone wrapping a typed nil node", obj: cache.DeletedFinalStateUnknown{Key: testNodeName, Obj: (*v1.Node)(nil)}},
		{name: "unrelated type", obj: &v1.Pod{}},
		{name: "nil", obj: nil},
		{name: "typed nil node", obj: (*v1.Node)(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := nodeFromObj(tt.obj)
			if got != tt.want || ok != (tt.want != nil) {
				t.Errorf("nodeFromObj() = %p, %v; want %p, %v", got, ok, tt.want, tt.want != nil)
			}
		})
	}
}
