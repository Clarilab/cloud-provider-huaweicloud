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
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"k8s.io/klog/v2"

	"github.com/huaweicloud/huaweicloud-sdk-go-v3/core/sdkerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	DefaultInitDelay = 2 * time.Second
	DefaultFactor    = 1.02
	DefaultSteps     = 30
	NotFound         = 404
	MaxPoolSize      = 2000
)

func IsNotFound(err error) bool {
	if status.Code(err) == codes.NotFound {
		return true
	}
	if e, ok := err.(sdkerr.ServiceResponseError); ok {
		return e.StatusCode == NotFound
	}
	if e, ok := err.(*sdkerr.ServiceResponseError); ok {
		return e.StatusCode == NotFound
	}
	return false
}

// WaitForCompleted wait for completion, interval 2s+, up to 30 pols
func WaitForCompleted(condition wait.ConditionFunc) error {
	backoff := wait.Backoff{
		Duration: DefaultInitDelay,
		Factor:   DefaultFactor,
		Steps:    DefaultSteps,
	}
	return wait.ExponentialBackoff(backoff, condition)
}

type JobHandle func()

// ExecutePool runs submitted jobs on a fixed number of worker goroutines. Stop is
// permanent: a stopped pool does not start again and rejects new jobs.
type ExecutePool struct {
	workerNum int
	queueCh   chan JobHandle

	mu sync.Mutex
	// stopCh stops the workers of the latest Start; nil until the pool was started.
	stopCh chan struct{}
	// done is closed by Stop.
	done     chan struct{}
	stopOnce sync.Once
}

func NewExecutePool(size int) *ExecutePool {
	return &ExecutePool{
		workerNum: size,
		queueCh:   make(chan JobHandle, MaxPoolSize),
		done:      make(chan struct{}),
	}
}

// Start starts the workers. Starting a started pool replaces its workers, starting a
// stopped pool does nothing.
//
// nolint: revive
func (w *ExecutePool) Start() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.isStopped() {
		klog.Warning("goroutine pool is stopped, not starting it again")
		return
	}
	// Make sure it is not started repeatedly.
	if w.stopCh != nil {
		close(w.stopCh)
	}
	stopCh := make(chan struct{})
	w.stopCh = stopCh

	for i := 0; i < w.workerNum; i++ {
		klog.Infof("start goroutine pool handler: %v/%v", i, w.workerNum)
		go func() {
			for {
				select {
				case handler := <-w.queueCh:
					runJob(handler)
				case <-stopCh:
					klog.Info("goroutine pool stopping")
					return
				case <-w.done:
					klog.Info("goroutine pool stopping")
					return
				}
			}
		}()
	}

	go func() {
		exit := make(chan os.Signal, 1)
		signal.Notify(exit, os.Interrupt, syscall.SIGTERM)
		<-exit
		w.Stop()
	}()
}

// runJob runs job and recovers a panic, so that one failing job does not crash the
// process or stop the worker.
func runJob(job JobHandle) {
	defer func() {
		if r := recover(); r != nil {
			klog.Errorf("goroutine pool job panicked, continuing with the next job: %v\n%s", r, debug.Stack())
		}
	}()
	job()
}

func (w *ExecutePool) isStopped() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// Stop stops the workers. Jobs that are still queued are dropped. It may be called
// several times and on a pool that was never started.
func (w *ExecutePool) Stop() {
	w.stopOnce.Do(func() {
		close(w.done)
	})
}

// Submit queues work and reports whether it was accepted. It blocks while the queue is
// full. Work submitted to a stopped pool is rejected (logged, not run); work submitted
// before Start runs once the pool is started.
func (w *ExecutePool) Submit(work JobHandle) bool {
	if w.isStopped() {
		klog.Warning("goroutine pool is stopped, dropping the submitted job")
		return false
	}
	select {
	case w.queueCh <- work:
		return true
	case <-w.done:
		klog.Warning("goroutine pool is stopped, dropping the submitted job")
		return false
	}
}
