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

	"sigs.k8s.io/cloud-provider-huaweicloud/pkg/common"
)

func TestParseInstanceID(t *testing.T) {
	tests := []struct {
		name       string
		providerID string
		wantID     string
		wantErr    bool
	}{
		{
			name:       "standard provider ID",
			providerID: "huaweicloud:///i-123",
			wantID:     "i-123",
		},
		{
			name:       "provider ID with a single slash",
			providerID: "huaweicloud://i-123",
			wantID:     "i-123",
		},
		{
			name:       "bare instance ID",
			providerID: "i-123",
			wantID:     "i-123",
		},
		{
			name:       "empty provider ID",
			providerID: "",
			wantErr:    true,
		},
		{
			name:       "provider ID of another cloud",
			providerID: "aws:///i-123",
			wantErr:    true,
		},
		{
			name:       "provider ID without instance ID",
			providerID: "huaweicloud://",
			wantErr:    true,
		},
		{
			name:       "provider ID with empty instance ID",
			providerID: "huaweicloud:///",
			wantErr:    true,
		},
		{
			name:       "provider ID with a nested path",
			providerID: "huaweicloud:///i-123/subnet",
			wantErr:    true,
		},
		{
			name:       "provider ID with a trailing slash",
			providerID: "huaweicloud:///i-123/",
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotID, err := parseInstanceID(tt.providerID)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseInstanceID(%q) error = %v, wantErr %v", tt.providerID, err, tt.wantErr)
			}
			if gotID != tt.wantID {
				t.Errorf("parseInstanceID(%q) = %q, want %q", tt.providerID, gotID, tt.wantID)
			}
		})
	}
}

func TestGetInstanceFlavor(t *testing.T) {
	tests := []struct {
		name    string
		flavor  *ecsmodel.ServerFlavor
		want    string
		wantErr bool
	}{
		{name: "name", flavor: &ecsmodel.ServerFlavor{Id: "example.flavor.id", Name: "example.flavor.name"}, want: "example.flavor.name"},
		{name: "only id", flavor: &ecsmodel.ServerFlavor{Id: "example.flavor.id"}, want: "example.flavor.id"},
		{name: "neither", flavor: &ecsmodel.ServerFlavor{}, wantErr: true},
		{name: "no flavor", flavor: nil, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := getInstanceFlavor(&ecsmodel.ServerDetail{Flavor: tt.flavor})
			if got != tt.want || (err != nil) != tt.wantErr {
				t.Errorf("getInstanceFlavor() = %q, %v; want %q, error: %v", got, err, tt.want, tt.wantErr)
			}
		})
	}
}

func TestInstanceForNode(t *testing.T) {
	const (
		providerID     = "huaweicloud:///00000000-0000-0000-0000-000000000001"
		byIDInstance   = "00000000-0000-0000-0000-000000000001"
		byNameInstance = "00000000-0000-0000-0000-000000000002"
		nodeName       = "example-node-1"
	)
	notFound := status.Error(codes.NotFound, "example: instance has been deleted")
	otherErr := errors.New("example: internal error")

	tests := []struct {
		name       string
		providerID string
		mode       string
		byIDErr    error
		byNameErr  error
		want       string
		wantErr    error
		wantCalls  []string
	}{
		{name: "by provider ID", providerID: providerID, want: byIDInstance, wantCalls: []string{"byProviderID"}},
		{
			name: "by provider ID, providerID-only", providerID: providerID, mode: getNodeByProviderIDOnly,
			want: byIDInstance, wantCalls: []string{"byProviderID"},
		},
		{name: "no provider ID", want: byNameInstance, wantCalls: []string{"byNodeName"}},
		{name: "no provider ID, providerID-only", mode: getNodeByProviderIDOnly, want: byNameInstance, wantCalls: []string{"byNodeName"}},
		{
			name: "provider ID not found falls back by default", providerID: providerID, byIDErr: notFound,
			want: byNameInstance, wantCalls: []string{"byProviderID", "byNodeName"},
		},
		{
			name: "provider ID error falls back by default", providerID: providerID, byIDErr: otherErr,
			want: byNameInstance, wantCalls: []string{"byProviderID", "byNodeName"},
		},
		{
			// A DELETED instance must not resolve to another VM via the node name.
			name: "provider ID not found, providerID-only", providerID: providerID, mode: getNodeByProviderIDOnly,
			byIDErr: notFound, wantErr: notFound, wantCalls: []string{"byProviderID"},
		},
		{
			name: "provider ID error, providerID-only", providerID: providerID, mode: getNodeByProviderIDOnly,
			byIDErr: otherErr, wantErr: otherErr, wantCalls: []string{"byProviderID"},
		},
		{
			name: "node name error", byNameErr: otherErr, wantErr: otherErr, wantCalls: []string{"byNodeName"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := []string{}
			byProviderID := func(id string) (*ecsmodel.ServerDetail, error) {
				calls = append(calls, "byProviderID")
				if id != providerID {
					t.Errorf("byProviderID(%q), want %q", id, providerID)
				}
				if tt.byIDErr != nil {
					return nil, tt.byIDErr
				}
				return &ecsmodel.ServerDetail{Id: byIDInstance}, nil
			}
			byNodeName := func(name string) (*ecsmodel.ServerDetail, error) {
				calls = append(calls, "byNodeName")
				if name != nodeName {
					t.Errorf("byNodeName(%q), want %q", name, nodeName)
				}
				if tt.byNameErr != nil {
					return nil, tt.byNameErr
				}
				return &ecsmodel.ServerDetail{Id: byNameInstance}, nil
			}
			node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}, Spec: v1.NodeSpec{ProviderID: tt.providerID}}

			got, err := instanceForNode(node, tt.mode, byProviderID, byNodeName)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("instanceForNode() error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == notFound && !common.IsNotFound(err) {
				t.Errorf("instanceForNode() error %v is no longer NotFound", err)
			}
			gotID := ""
			if got != nil {
				gotID = got.Id
			}
			if gotID != tt.want {
				t.Errorf("instanceForNode() = %q, want %q", gotID, tt.want)
			}
			if !slices.Equal(calls, tt.wantCalls) {
				t.Errorf("lookups = %q, want %q", calls, tt.wantCalls)
			}
		})
	}
}
