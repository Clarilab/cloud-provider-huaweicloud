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

package wrapper

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/huaweicloud/huaweicloud-sdk-go-v3/core"
	"github.com/huaweicloud/huaweicloud-sdk-go-v3/core/auth/basic"
	sdkconfig "github.com/huaweicloud/huaweicloud-sdk-go-v3/core/config"
	elb "github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v3"
	"github.com/huaweicloud/huaweicloud-sdk-go-v3/services/elb/v3/model"
)

// Synthetic identifiers; the requests only reach a loopback test server.
const (
	testProjectID = "00000000000000000000000000000000"
	testPoolID    = "00000000-0000-0000-0000-000000000100"
)

// fakeMemberServer serves the ELB v3 member list API for a pool with total members:
// it honours limit and marker unless ignoreMarker is set, and only returns
// page_info.next_marker if withNextMarker is set. If nextMarkers is set, the n-th
// response returns nextMarkers[n % len(nextMarkers)] as next_marker instead.
type fakeMemberServer struct {
	total          int
	ignoreMarker   bool
	withNextMarker bool
	nextMarkers    []string

	mu       sync.Mutex
	requests []string // "limit=<limit> marker=<marker>"
}

func testMemberID(i int) string {
	return fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
}

func (f *fakeMemberServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if want := "/v3/" + testProjectID + "/elb/pools/" + testPoolID + "/members"; r.URL.Path != want {
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		return
	}
	q := r.URL.Query()
	f.mu.Lock()
	f.requests = append(f.requests, "limit="+q.Get("limit")+" marker="+q.Get("marker"))
	n := len(f.requests) - 1
	f.mu.Unlock()

	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil {
		http.Error(w, "missing limit", http.StatusBadRequest)
		return
	}
	start := 0
	if marker := q.Get("marker"); marker != "" && !f.ignoreMarker {
		for i := 0; i < f.total; i++ {
			if testMemberID(i) == marker {
				start = i + 1
			}
		}
	}
	end := min(start+limit, f.total)

	members := []map[string]interface{}{}
	for i := start; i < end; i++ {
		members = append(members, map[string]interface{}{
			"id":            testMemberID(i),
			"address":       fmt.Sprintf("192.0.2.%d", i%250+1),
			"protocol_port": 30000 + i,
		})
	}
	pageInfo := map[string]interface{}{"current_count": len(members)}
	if f.withNextMarker && len(members) > 0 {
		pageInfo["next_marker"] = members[len(members)-1]["id"]
	}
	if len(f.nextMarkers) > 0 {
		pageInfo["next_marker"] = f.nextMarkers[n%len(f.nextMarkers)]
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"request_id": "00000000-0000-0000-0000-000000000000",
		"members":    members,
		"page_info":  pageInfo,
	})
}

// newTestElbClient returns an ELB v3 SDK client that sends its requests to srv.
func newTestElbClient(t *testing.T, srv *httptest.Server) *elb.ElbClient {
	t.Helper()
	credentials, err := basic.NewCredentialsBuilder().
		WithAk("AK-EXAMPLE").
		WithSk("SK-EXAMPLE").
		WithProjectId(testProjectID).
		SafeBuild()
	if err != nil {
		t.Fatal(err)
	}
	hc, err := core.NewHcHttpClientBuilder().
		WithEndpoints([]string{srv.URL}).
		WithCredential(credentials).
		WithHttpConfig(sdkconfig.DefaultHttpConfig().WithHttpTransport(&http.Transport{})).
		SafeBuild()
	if err != nil {
		t.Fatal(err)
	}
	return elb.NewElbClient(hc)
}

func TestListAllMembers(t *testing.T) {
	int32p := func(v int32) *int32 { return &v }
	pageRequests := func(limit string, markers ...int) []string {
		reqs := []string{"limit=" + limit + " marker="}
		for _, m := range markers {
			reqs = append(reqs, "limit="+limit+" marker="+testMemberID(m))
		}
		return reqs
	}

	tests := []struct {
		name           string
		total          int
		limit          *int32
		withNextMarker bool
		ignoreMarker   bool
		nextMarkers    []string
		wantRequests   []string
		wantErr        bool
	}{
		{
			name: "several pages with next_marker", total: 5, limit: int32p(2), withNextMarker: true,
			wantRequests: pageRequests("2", 1, 3),
		},
		{
			name: "several pages, marker from the last member", total: 5, limit: int32p(2),
			wantRequests: pageRequests("2", 1, 3),
		},
		{
			// A full last page needs one more (empty) request.
			name: "exact multiple of the page size", total: 4, limit: int32p(2), withNextMarker: true,
			wantRequests: pageRequests("2", 1, 3),
		},
		{
			name: "more than 100 members with the controller's page size", total: 250, limit: int32p(100),
			withNextMarker: true, wantRequests: pageRequests("100", 99, 199),
		},
		{
			name: "single page", total: 1, limit: int32p(2), withNextMarker: true,
			wantRequests: pageRequests("2"),
		},
		{
			name: "empty pool", total: 0, limit: int32p(2),
			wantRequests: pageRequests("2"),
		},
		{
			name: "no limit uses the API maximum", total: 3,
			wantRequests: pageRequests("2000"),
		},
		{
			name: "server ignoring the marker is an error, not a loop", total: 4, limit: int32p(2),
			withNextMarker: true, ignoreMarker: true, wantRequests: pageRequests("2", 1), wantErr: true,
		},
		{
			// next_marker alternates A, B, A, B: the third page would repeat marker A.
			name: "alternating markers are an error, not a loop", total: 4, limit: int32p(2), ignoreMarker: true,
			nextMarkers:  []string{testMemberID(0), testMemberID(1)},
			wantRequests: pageRequests("2", 0, 1), wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeMemberServer{
				total: tt.total, withNextMarker: tt.withNextMarker, ignoreMarker: tt.ignoreMarker, nextMarkers: tt.nextMarkers,
			}
			srv := httptest.NewServer(fake)
			defer srv.Close()

			req := &model.ListMembersRequest{PoolId: testPoolID, Limit: tt.limit}
			members, err := listAllMembers(newTestElbClient(t, srv), req)

			if (err != nil) != tt.wantErr {
				t.Fatalf("listAllMembers() error = %v, want error: %v", err, tt.wantErr)
			}
			if req.Marker != nil || (tt.limit == nil) != (req.Limit == nil) {
				t.Errorf("listAllMembers() modified the request: %+v", req)
			}
			fake.mu.Lock()
			requests := slices.Clone(fake.requests)
			fake.mu.Unlock()
			if !slices.Equal(requests, tt.wantRequests) {
				t.Errorf("requests = %q, want %q", requests, tt.wantRequests)
			}
			if tt.wantErr {
				return
			}
			got := []string{}
			for _, m := range members {
				got = append(got, m.Id)
			}
			want := []string{}
			for i := 0; i < tt.total; i++ {
				want = append(want, testMemberID(i))
			}
			if !slices.Equal(got, want) {
				t.Errorf("listAllMembers() returned %d members %q, want %d", len(got), got, len(want))
			}
		})
	}
}
