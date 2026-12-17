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
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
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
		{
			name:     "SDK 404 as pointer",
			err:      &sdkerr.ServiceResponseError{StatusCode: 404},
			expected: true,
		},
		{
			name:     "SDK 404 wrapped with %w",
			err:      fmt.Errorf("example list members: %w", sdkerr.ServiceResponseError{StatusCode: 404}),
			expected: true,
		},
		{
			name:     "SDK 404 joined with another error",
			err:      errors.Join(errors.New("example other port failed"), &sdkerr.ServiceResponseError{StatusCode: 404}),
			expected: true,
		},
		{
			name:     "SDK 409 wrapped with %w",
			err:      fmt.Errorf("example add member: %w", sdkerr.ServiceResponseError{StatusCode: 409}),
			expected: false,
		},
		{
			name:     "SDK 404 wrapped with %v loses the type",
			err:      fmt.Errorf("example: %v", sdkerr.ServiceResponseError{StatusCode: 404}),
			expected: false,
		},
		{
			name:     "nil",
			err:      nil,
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
		pool := newExecutePoolWithQueueSize(1, 1)
		if !pool.Submit(func() {}) {
			t.Fatal("Submit() = false, want true")
		}
		var ran, dropped atomic.Int32
		result := make(chan bool)
		go func() {
			result <- pool.SubmitWithOnDrop(func() { ran.Add(1) }, func() { dropped.Add(1) })
		}()
		pool.Stop()
		select {
		case ok := <-result:
			// Stop drains the queue, so the blocked send may succeed: then the job
			// counts as queued and is dropped; otherwise it is rejected.
			if want := int32(0); ok {
				want = 1
				if dropped.Load() != want {
					t.Errorf("queued job after Stop(): onDrop calls = %d, want %d", dropped.Load(), want)
				}
			} else if dropped.Load() != want {
				t.Errorf("rejected job: onDrop calls = %d, want %d", dropped.Load(), want)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Submit() still blocked after Stop()")
		}
		if ran.Load() != 0 {
			t.Error("job submitted around Stop() ran")
		}
	})

	t.Run("submit after stop does not call onDrop", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Stop()
		dropped := false
		if pool.SubmitWithOnDrop(func() {}, func() { dropped = true }) || dropped {
			t.Error("SubmitWithOnDrop() after Stop() accepted the job or called onDrop")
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

// blockWorker occupies the only worker of pool until the returned release function is
// called; release waits until the blocking job returned.
func blockWorker(t *testing.T, pool *ExecutePool) (release func()) {
	t.Helper()
	started, unblock, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	if !pool.Submit(func() {
		close(started)
		<-unblock
		close(finished)
	}) {
		t.Fatal("Submit() = false, want true")
	}
	waitForJob(t, started, "the blocking job")
	return func() {
		close(unblock)
		waitForJob(t, finished, "the blocking job to return")
	}
}

func TestExecutePoolDropsQueuedJobsOnStop(t *testing.T) {
	pool := NewExecutePool(1)
	pool.Start()
	release := blockWorker(t, pool)

	var ran, dropped atomic.Int32
	if !pool.SubmitWithOnDrop(func() { ran.Add(1) }, func() { dropped.Add(1) }) {
		t.Fatal("SubmitWithOnDrop() = false, want true")
	}
	pool.Stop()
	if dropped.Load() != 1 {
		t.Errorf("onDrop calls after Stop() = %d, want 1", dropped.Load())
	}
	release()
	// Give the worker the chance to (wrongly) pick up the job.
	time.Sleep(10 * time.Millisecond)
	if ran.Load() != 0 || dropped.Load() != 1 {
		t.Errorf("job runs, onDrop calls = %d, %d; want 0, 1", ran.Load(), dropped.Load())
	}
}

func TestExecutePoolWorkerDropsJobsReceivedAfterStop(t *testing.T) {
	// The worker selects between the queue and done; when both are ready it may receive
	// the job and must drop it. Stop is bypassed (it would drain the queue first). select
	// picks randomly, so the scenario is repeated: a worker that runs received jobs
	// after Stop passes all iterations only with probability 2^-20.
	for i := 0; i < 20; i++ {
		pool := newExecutePoolWithQueueSize(1, 1)
		pool.Start()
		release := blockWorker(t, pool)

		var ran, dropped atomic.Int32
		pool.queueCh <- queuedJob{run: func() { ran.Add(1) }, onDrop: func() { dropped.Add(1) }}
		pool.stopOnce.Do(func() { close(pool.done) })
		release()
		// The worker now either receives the job or exits; give it time to handle it.
		deadline := time.Now().Add(20 * time.Millisecond)
		for ran.Load() == 0 && dropped.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if ran.Load() != 0 {
			t.Fatalf("iteration %d: job received after Stop() ran", i)
		}
		pool.drain()
	}
}

func TestExecutePoolStartStopDoesNotLeakGoroutines(t *testing.T) {
	// Let goroutines of earlier tests exit.
	warmup := NewExecutePool(1)
	warmup.Start()
	warmup.Stop()
	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	for i := 0; i < 50; i++ {
		pool := NewExecutePool(5)
		pool.Start()
		pool.Stop()
	}

	const tolerance = 3
	deadline := time.Now().Add(30 * time.Second)
	for runtime.NumGoroutine() > baseline+tolerance && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > baseline+tolerance {
		t.Errorf("goroutines after 50 Start/Stop cycles = %d, baseline %d (tolerance %d)", n, baseline, tolerance)
	}
}

func TestExecutePoolDoesNotHandleSignals(t *testing.T) {
	// The test receives SIGTERM itself, so that the signal does not terminate the test
	// binary. A pool that also subscribed to SIGTERM (as it used to) would stop.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)

	pool := NewExecutePool(1)
	pool.Start()
	defer pool.Stop()

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("failed to send SIGTERM: %v", err)
	}
	select {
	case <-signals:
	case <-time.After(30 * time.Second):
		t.Fatal("SIGTERM not received")
	}
	// Give a subscribed pool time to react to the same signal.
	time.Sleep(100 * time.Millisecond)

	if pool.isStopped() {
		t.Fatal("the pool stopped on SIGTERM: a library type must not handle process signals")
	}
	ran := make(chan struct{})
	if !pool.Submit(func() { close(ran) }) {
		t.Fatal("Submit() after SIGTERM = false, want true")
	}
	waitForJob(t, ran, "a job after SIGTERM")
}

func TestExecutePoolWait(t *testing.T) {
	t.Run("running job finishes, queued jobs are dropped", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Start()
		started, release := make(chan struct{}), make(chan struct{})
		var finished atomic.Bool
		pool.Submit(func() {
			close(started)
			<-release
			finished.Store(true)
		})
		waitForJob(t, started, "the running job")

		var queuedRan, dropped atomic.Int32
		if !pool.SubmitWithOnDrop(func() { queuedRan.Add(1) }, func() { dropped.Add(1) }) {
			t.Fatal("SubmitWithOnDrop() = false, want true")
		}
		pool.Stop()
		if dropped.Load() != 1 {
			t.Errorf("onDrop calls after Stop() = %d, want 1", dropped.Load())
		}

		waited := make(chan bool)
		go func() { waited <- pool.Wait(context.Background()) }()
		select {
		case <-waited:
			t.Fatal("Wait() returned while a job was still running")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		select {
		case ok := <-waited:
			if !ok || !finished.Load() {
				t.Errorf("Wait() = %v, running job finished = %v; want true, true", ok, finished.Load())
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Wait() did not return after the running job finished")
		}
		if queuedRan.Load() != 0 {
			t.Error("a queued job ran after Stop()")
		}
	})

	t.Run("timeout", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Start()
		started, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		pool.Submit(func() {
			close(started)
			<-release
		})
		waitForJob(t, started, "the running job")
		pool.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if pool.Wait(ctx) {
			t.Error("Wait() = true while a job is still running, want false after the timeout")
		}
	})

	t.Run("never started", func(t *testing.T) {
		pool := NewExecutePool(1)
		pool.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if !pool.Wait(ctx) {
			t.Error("Wait() on a pool that was never started = false, want true")
		}
	})
}
