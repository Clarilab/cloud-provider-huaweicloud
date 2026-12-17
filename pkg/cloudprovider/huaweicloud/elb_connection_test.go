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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// roundTripperFunc lets the test capture outgoing requests without network access.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Credentials below are synthetic placeholders; no request leaves the process.
func TestNewELBClientEndpoints(t *testing.T) {
	c := NewELBClient("myhuaweicloud.com", "eu-west-101", "project-id-example", "AK-EXAMPLE", "SK-EXAMPLE")

	if got, want := c.elbClient.Endpoint, "https://elb.eu-west-101.myhuaweicloud.com"; got != want {
		t.Errorf("elb endpoint = %q, want %q", got, want)
	}
	if got, want := c.ecsClient.Endpoint, "https://ecs.eu-west-101.myhuaweicloud.com"; got != want {
		t.Errorf("ecs endpoint = %q, want %q", got, want)
	}
	if c.elbClient.TenantId != "project-id-example" || c.ecsClient.TenantId != "project-id-example" {
		t.Errorf("project id not propagated")
	}
}

func TestELBClientRequestsUseExpectedHosts(t *testing.T) {
	var hosts []string
	rt := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.Method+" "+r.URL.Host+r.URL.Path)
		rec := httptest.NewRecorder()
		rec.WriteString(`{"quotas":{"resources":[]},"servers":[]}`)
		return rec.Result(), nil
	})

	c := NewELBClient("myhuaweicloud.com", "eu-west-0", "pid", "AK-EXAMPLE", "SK-EXAMPLE")
	c.elbClient.Client = &http.Client{Transport: rt}
	c.ecsClient.Client = &http.Client{Transport: rt}

	if _, err := c.Quota(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListMachines(); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"GET elb.eu-west-0.myhuaweicloud.com/v1.0/pid/elbaas/quotas",
		"GET ecs.eu-west-0.myhuaweicloud.com/v2/pid/servers/detail",
	}
	if strings.Join(hosts, "\n") != strings.Join(want, "\n") {
		t.Errorf("requests = %v, want %v", hosts, want)
	}
}
