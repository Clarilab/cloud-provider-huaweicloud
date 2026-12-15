/*
Copyright 2022 The Kubernetes Authors.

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

package common

import (
	"fmt"
	"testing"
	"time"

	"github.com/huaweicloud/huaweicloud-sdk-go-v3/core/sdkerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestIsNotFound(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "test1",
			err:      status.Error(codes.NotFound, "not found"),
			expected: true,
		},
		{
			name:     "test2",
			err:      status.Error(codes.Internal, "Internal"),
			expected: false,
		},
		{
			name:     "test3",
			err:      status.Error(codes.Unavailable, "Unavailable"),
			expected: false,
		},
		{
			name:     "test4",
			err:      sdkerr.ServiceResponseError{StatusCode: 404},
			expected: true,
		},
		{
			name:     "test5",
			err:      sdkerr.ServiceResponseError{StatusCode: 200},
			expected: false,
		},
		{
			name:     "test6",
			err:      fmt.Errorf("404 not found"),
			expected: false,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			b := IsNotFound(testCase.err)
			if b != testCase.expected {
				t.Fatalf("expected: %v, got : %v", testCase.expected, b)
			}
		})
	}
}

func TestWaitForCompleted(t *testing.T) {
	count := 0
	tests := []struct {
		name      string
		condition wait.ConditionFunc
		hasErr    bool
	}{
		{
			name: "test1",
			condition: func() (done bool, err error) {
				for {
					count++
					return count >= 3, nil
				}
			},
			hasErr: false,
		},
		{
			name: "test2",
			condition: func() (done bool, err error) {
				for {
					count++
					return count >= 3, fmt.Errorf("err")
				}
			},
			hasErr: true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			hasErr := WaitForCompleted(testCase.condition) == nil
			if hasErr == testCase.hasErr {
				t.Fatalf("expected: %v, got : %v", testCase.hasErr, hasErr)
			}
		})
	}
}

// waitForJob fails the test if ch does not deliver within a generous bound.
func waitForJob(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestExecutePoolRecoversPanics(t *testing.T) {
	pool := NewExecutePool(1)
	pool.Start()
	defer pool.Stop()

	if !pool.Submit(func() { panic("example job failure") }) {
		t.Fatal("Submit() = false, want true")
	}
	// The single worker survives the panic and runs the next job.
	ran := make(chan struct{})
	if !pool.Submit(func() { close(ran) }) {
		t.Fatal("Submit() = false, want true")
	}
	waitForJob(t, ran, "the job after the panicking one")
}

func TestExecutePoolStop(t *testing.T) {
	t.Run("double stop", func(t *testing.T) {
		pool := NewExecutePool(2)
		pool.Start()
		pool.Stop()
		pool.Stop()
	})

	t.Run("submit after stop", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Start()
		pool.Stop()
		ran := false
		if pool.Submit(func() { ran = true }) {
			t.Error("Submit() after Stop() = true, want false")
		}
		if ran {
			t.Error("job submitted after Stop() ran synchronously")
		}
	})

	t.Run("stop before start", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Stop() // must not block
		pool.Start()
		if pool.Submit(func() {}) {
			t.Error("Submit() on a pool stopped before Start() = true, want false")
		}
	})

	t.Run("submit blocked on a full queue returns on stop", func(t *testing.T) {
		pool := &ExecutePool{workerNum: 1, queueCh: make(chan JobHandle, 1), done: make(chan struct{})}
		if !pool.Submit(func() {}) {
			t.Fatal("Submit() = false, want true")
		}
		result := make(chan bool)
		go func() { result <- pool.Submit(func() {}) }()
		pool.Stop()
		select {
		case ok := <-result:
			if ok {
				t.Error("blocked Submit() = true after Stop(), want false")
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Submit() still blocked after Stop()")
		}
	})

	t.Run("jobs submitted before start run after start", func(t *testing.T) {
		pool := NewExecutePool(1)
		defer pool.Stop()
		ran := make(chan struct{})
		if !pool.Submit(func() { close(ran) }) {
			t.Fatal("Submit() = false, want true")
		}
		pool.Start()
		waitForJob(t, ran, "the job submitted before Start()")
	})

	t.Run("restart replaces the workers", func(t *testing.T) {
		pool := NewExecutePool(1)
		defer pool.Stop()
		pool.Start()
		pool.Start()
		ran := make(chan struct{})
		if !pool.Submit(func() { close(ran) }) {
			t.Fatal("Submit() = false, want true")
		}
		waitForJob(t, ran, "a job after the restart")
	})
}
