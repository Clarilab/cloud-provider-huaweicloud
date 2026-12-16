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

package mutexkv

import (
	"fmt"
	"sync"

	"k8s.io/klog/v2"
)

// MutexKV is a simple key/value store for arbitrary mutexes. It can be used to
// serialize changes across arbitrary collaborators that share knowledge of the
// keys they must serialize on. The mutexes are not reentrant. A key's mutex is
// removed from the store once nobody holds or waits for it, so the store does not
// grow with every key ever used (e.g. every Service ever reconciled).
type MutexKV struct {
	lock  sync.Mutex
	store map[string]*refMutex
}

// refMutex is the mutex of a key and the number of goroutines holding or waiting for
// it. refs is guarded by MutexKV.lock.
type refMutex struct {
	mu   sync.Mutex
	refs int
}

// Lock Locks the mutex for the given key. Caller is responsible for calling Unlock
// for the same key
func (m *MutexKV) Lock(key string) {
	klog.V(5).Infof("Locking %q", key)
	m.lock.Lock()
	entry, ok := m.store[key]
	if !ok {
		entry = &refMutex{}
		m.store[key] = entry
	}
	entry.refs++
	m.lock.Unlock()

	entry.mu.Lock()
	klog.V(5).Infof("Locked %q", key)
}

// Unlock the mutex for the given key. Caller must have called Lock for the same key
// first; unlocking a key that is not locked panics.
func (m *MutexKV) Unlock(key string) {
	klog.V(5).Infof("Unlocking %q", key)
	m.lock.Lock()
	entry, ok := m.store[key]
	if !ok {
		m.lock.Unlock()
		panic(fmt.Sprintf("mutexkv: Unlock of unlocked key %q", key))
	}
	entry.refs--
	if entry.refs == 0 {
		// Nobody holds (except the caller) or waits for the mutex anymore; a later Lock
		// creates a new one.
		delete(m.store, key)
	}
	m.lock.Unlock()

	entry.mu.Unlock()
	klog.V(5).Infof("Unlocked %q", key)
}

// NewMutexKV returns a properly initialized MutexKV
func NewMutexKV() *MutexKV {
	return &MutexKV{
		store: make(map[string]*refMutex),
	}
}
