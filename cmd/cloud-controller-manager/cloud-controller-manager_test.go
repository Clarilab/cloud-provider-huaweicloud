/*
Copyright 2024 The Kubernetes Authors.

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

package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	cloudprovider "k8s.io/cloud-provider"
)

// fakeCloud is a cloud provider for the shutdown tests. It embeds the (nil)
// cloudprovider.Interface, so only the Shutdown method below is used; handleShutdown
// never calls any other method.
type fakeCloud struct {
	cloudprovider.Interface
	shutdown func(context.Context) error
}

func (f *fakeCloud) Shutdown(ctx context.Context) error { return f.shutdown(ctx) }

func TestHandleShutdown(t *testing.T) {
	// cancelled returns an already done context, like signal.NotifyContext after a
	// signal.
	cancelled := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}

	// run calls handleShutdown with the cancelled context and recorders for the
	// signal interception stop and the process exit. It returns how often each was
	// called and how long handleShutdown took.
	run := func(t *testing.T, getCloud func() cloudprovider.Interface, timeout time.Duration) (int32, int32, time.Duration) {
		t.Helper()
		exits, stops := &atomic.Int32{}, &atomic.Int32{}
		start := time.Now()
		handleShutdown(cancelled(), func() { stops.Add(1) }, getCloud, timeout, func(code int) {
			if code != 0 {
				t.Errorf("exit(%d), want exit(0)", code)
			}
			exits.Add(1)
		})
		return exits.Load(), stops.Load(), time.Since(start)
	}

	t.Run("no cloud: exit once", func(t *testing.T) {
		exits, stops, _ := run(t, func() cloudprovider.Interface { return nil }, time.Second)
		if exits != 1 || stops != 1 {
			t.Errorf("exit calls = %d, stopSignals calls = %d; want 1, 1", exits, stops)
		}
	})

	t.Run("cloud with Shutdown: shutdown, then exit", func(t *testing.T) {
		var shutdownCalls atomic.Int32
		cloud := &fakeCloud{shutdown: func(context.Context) error {
			shutdownCalls.Add(1)
			return nil
		}}
		exits, stops, _ := run(t, func() cloudprovider.Interface { return cloud }, time.Second)
		if shutdownCalls.Load() != 1 {
			t.Errorf("Shutdown calls = %d, want 1", shutdownCalls.Load())
		}
		if exits != 1 || stops != 1 {
			t.Errorf("exit calls = %d, stopSignals calls = %d; want 1, 1", exits, stops)
		}
	})

	t.Run("Shutdown blocks: exit after the timeout", func(t *testing.T) {
		const timeout = 100 * time.Millisecond
		// This Shutdown ignores ctx and never returns; handleShutdown must still
		// exit once the timeout passed.
		block := make(chan struct{})
		t.Cleanup(func() { close(block) })
		cloud := &fakeCloud{shutdown: func(context.Context) error {
			<-block
			return nil
		}}
		exits, stops, elapsed := run(t, func() cloudprovider.Interface { return cloud }, timeout)
		if exits != 1 || stops != 1 {
			t.Errorf("exit calls = %d, stopSignals calls = %d; want 1, 1", exits, stops)
		}
		if elapsed < timeout {
			t.Errorf("handleShutdown returned after %s, want at least the %s timeout", elapsed, timeout)
		}
	})

	t.Run("Shutdown fails: still exit", func(t *testing.T) {
		cloud := &fakeCloud{shutdown: func(context.Context) error {
			return errors.New("synthetic shutdown failure")
		}}
		exits, stops, _ := run(t, func() cloudprovider.Interface { return cloud }, time.Second)
		if exits != 1 || stops != 1 {
			t.Errorf("exit calls = %d, stopSignals calls = %d; want 1, 1", exits, stops)
		}
	})
}
