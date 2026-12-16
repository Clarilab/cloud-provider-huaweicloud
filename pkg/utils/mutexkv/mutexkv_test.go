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

package mutexkv

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testKey      = "example-ns/example-svc"
	testOtherKey = "example-ns/other-svc"
)

// storeLen returns the number of keys in the store.
func (m *MutexKV) storeLen() int {
	m.lock.Lock()
	defer m.lock.Unlock()
	return len(m.store)
}

// refs returns the reference count of key, or 0 if it is not in the store.
func (m *MutexKV) refs(key string) int {
	m.lock.Lock()
	defer m.lock.Unlock()
	if entry, ok := m.store[key]; ok {
		return entry.refs
	}
	return 0
}

// waitUntil fails the test if cond does not become true within a generous bound.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestUnlockRemovesKey(t *testing.T) {
	m := NewMutexKV()
	m.Lock(testKey)
	if m.storeLen() != 1 || m.refs(testKey) != 1 {
		t.Fatalf("after Lock: keys = %d, refs = %d; want 1, 1", m.storeLen(), m.refs(testKey))
	}
	m.Unlock(testKey)
	if m.storeLen() != 0 {
		t.Errorf("after Unlock: keys = %d, want 0", m.storeLen())
	}

	// The key can be locked again.
	m.Lock(testKey)
	m.Unlock(testKey)
	if m.storeLen() != 0 {
		t.Errorf("after the second Unlock: keys = %d, want 0", m.storeLen())
	}
}

func TestDifferentKeysDoNotBlock(t *testing.T) {
	m := NewMutexKV()
	m.Lock(testKey)
	defer m.Unlock(testKey)

	done := make(chan struct{})
	go func() {
		m.Lock(testOtherKey)
		m.Unlock(testOtherKey)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("locking another key blocked")
	}
}

func TestWaiterKeepsKey(t *testing.T) {
	m := NewMutexKV()
	m.Lock(testKey)

	acquired := make(chan struct{})
	release := make(chan struct{})
	go func() {
		m.Lock(testKey)
		close(acquired)
		<-release
		m.Unlock(testKey)
	}()
	// The waiter is registered before it blocks on the mutex.
	waitUntil(t, "the waiter to register", func() bool { return m.refs(testKey) == 2 })

	select {
	case <-acquired:
		t.Fatal("second Lock of a held key did not block")
	default:
	}

	// Unlocking while a waiter exists must keep the entry (and hand the same mutex over).
	m.Unlock(testKey)
	<-acquired
	if m.refs(testKey) != 1 {
		t.Errorf("refs while the waiter holds the lock = %d, want 1", m.refs(testKey))
	}
	close(release)
	waitUntil(t, "the key to be removed", func() bool { return m.storeLen() == 0 })
}

func TestConcurrentLockersAreSerialized(t *testing.T) {
	m := NewMutexKV()
	const goroutines, iterations = 8, 200

	var inside atomic.Int32
	counter := 0 // not atomic: -race reports unserialized access
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				m.Lock(testKey)
				if n := inside.Add(1); n != 1 {
					t.Errorf("%d goroutines inside the critical section", n)
				}
				counter++
				inside.Add(-1)
				m.Unlock(testKey)
			}
		}()
	}
	wg.Wait()

	if counter != goroutines*iterations {
		t.Errorf("counter = %d, want %d", counter, goroutines*iterations)
	}
	if m.storeLen() != 0 {
		t.Errorf("keys after all lockers finished = %d, want 0", m.storeLen())
	}
}

func TestUnlockOfUnlockedKeyPanics(t *testing.T) {
	m := NewMutexKV()
	defer func() {
		if recover() == nil {
			t.Error("Unlock of an unlocked key did not panic")
		}
	}()
	m.Unlock(testKey)
}
