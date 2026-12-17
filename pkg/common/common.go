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
	"runtime/debug"
	"sync"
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
	// errors.As also finds SDK errors that were wrapped (%w) or joined (errors.Join), e.g.
	// by the per-port member sync, like status.Code does for gRPC statuses.
	var e sdkerr.ServiceResponseError
	if errors.As(err, &e) {
		return e.StatusCode == NotFound
	}
	var ep *sdkerr.ServiceResponseError
	if errors.As(err, &ep) && ep != nil {
		return ep.StatusCode == NotFound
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

// queuedJob is a job in the queue of an ExecutePool. onDrop, if set, is called instead of
// run if the job is dropped because the pool was stopped before a worker started it (see
// SubmitWithOnDrop).
type queuedJob struct {
	run    JobHandle
	onDrop func()
}

// ExecutePool runs submitted jobs on a fixed number of worker goroutines. Stop is
// permanent: a stopped pool does not start again, rejects new jobs and drops the queued
// ones. Stop does not wait for or interrupt running jobs, and a job that a worker
// dequeued just before Stop may still start (see Stop).
type ExecutePool struct {
	workerNum int
	queueCh   chan queuedJob

	mu sync.Mutex
	// stopCh stops the workers of the latest Start; nil until the pool was started.
	stopCh chan struct{}
	// done is closed by Stop.
	done     chan struct{}
	stopOnce sync.Once
	// workers counts the running worker goroutines, see Wait. Add is only called by
	// Start under mu, and Stop closes done under mu, so no Add happens after Stop.
	workers sync.WaitGroup
}

func NewExecutePool(size int) *ExecutePool {
	return newExecutePoolWithQueueSize(size, MaxPoolSize)
}

func newExecutePoolWithQueueSize(size, queueSize int) *ExecutePool {
	return &ExecutePool{
		workerNum: size,
		queueCh:   make(chan queuedJob, queueSize),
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
		w.workers.Add(1)
		go func() {
			defer w.workers.Done()
			for {
				select {
				case job := <-w.queueCh:
					// select picks randomly among ready cases, so a worker can receive a
					// job after Stop; it is dropped then (e.g. load balancer writes of a
					// replica that just lost its leader lease). This narrows, but does not
					// close, the window: a job dequeued just before Stop passes this check
					// and still starts. The lease-loss path exits the process right after
					// Stop, which also ends such jobs.
					if w.isStopped() {
						dropJob(job)
						continue
					}
					runJob(job.run)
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

// dropJob drops a dequeued job of a stopped pool and calls its onDrop on the calling
// goroutine: the Stop caller, a worker, or a submitter that drains after its send raced
// with Stop.
func dropJob(job queuedJob) {
	klog.V(4).Info("goroutine pool is stopped, dropping a queued job")
	if job.onDrop != nil {
		job.onDrop()
	}
}

// drain drops all queued jobs.
func (w *ExecutePool) drain() {
	for {
		select {
		case job := <-w.queueCh:
			dropJob(job)
		default:
			return
		}
	}
}

func (w *ExecutePool) isStopped() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// Stop stops the workers and drops the jobs still in the queue, calling their onDrop
// callbacks (see SubmitWithOnDrop), some of them on the calling goroutine. It does not
// wait for or interrupt running jobs; a job that a worker dequeued just before Stop may
// still start after Stop returned. It may be called several times and on a pool that
// was never started.
//
// The pool does not handle process signals: the owner stops it, e.g. on shutdown, and
// can then wait for the running jobs with Wait.
func (w *ExecutePool) Stop() {
	w.mu.Lock()
	w.stopOnce.Do(func() {
		close(w.done)
	})
	w.mu.Unlock()
	w.drain()
}

// Wait waits until the workers have exited after Stop, i.e. until the jobs that were
// running (or started in the window described at Stop) have returned, or until ctx is
// done. It reports whether the workers exited. It must only be called after Stop; it
// returns at once for a pool that was never started.
func (w *ExecutePool) Wait(ctx context.Context) bool {
	exited := make(chan struct{})
	go func() {
		w.workers.Wait()
		close(exited)
	}()
	select {
	case <-exited:
		return true
	case <-ctx.Done():
		return false
	}
}

// Submit is SubmitWithOnDrop without a drop callback.
func (w *ExecutePool) Submit(work JobHandle) bool {
	return w.SubmitWithOnDrop(work, nil)
}

// SubmitWithOnDrop queues work and reports whether it was queued. It blocks while the
// queue is full. Work submitted to a stopped pool is rejected (logged, not run, onDrop
// not called); work submitted before Start runs once the pool is started.
//
// Queued work (true returned) either starts on a worker or is dropped because the pool
// was stopped first; then onDrop, if not nil, is called instead of work, exactly once, so
// that callers can release resources held for the job. A job dequeued just before Stop
// may still start, see Stop.
//
// onDrop may run on the goroutine of the Stop caller, of a worker, or of any
// SubmitWithOnDrop call that drains the queue (this one or another submitter's). It
// must not block and must not take locks that callers of Stop or SubmitWithOnDrop may
// hold while calling them. For example, the EndpointSlice listener's onDrop
// (sliceReconcileQueue.release) only takes the queue's own mutex, which its schedule
// does not hold while submitting.
func (w *ExecutePool) SubmitWithOnDrop(work JobHandle, onDrop func()) bool {
	if w.isStopped() {
		klog.Warning("goroutine pool is stopped, dropping the submitted job")
		return false
	}
	select {
	case w.queueCh <- queuedJob{run: work, onDrop: onDrop}:
		// Stop may have drained the queue between the check above and the send: drop
		// what is queued now, so that the job does not stay queued forever.
		if w.isStopped() {
			w.drain()
		}
		return true
	case <-w.done:
		klog.Warning("goroutine pool is stopped, dropping the submitted job")
		return false
	}
}
