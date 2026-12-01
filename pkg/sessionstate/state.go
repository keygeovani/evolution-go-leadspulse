// Package sessionstate owns concurrent registries and per-generation stop signals.
package sessionstate

import "sync"

// Map protects shared runtime pointers across HTTP handlers and WhatsMeow goroutines.
type Map[V comparable] struct {
	mu sync.RWMutex
	values map[string]V
}
func NewMap[V comparable]() *Map[V] { return &Map[V]{values: make(map[string]V)} }
func (m *Map[V]) Load(key string) (V, bool) { m.mu.RLock(); defer m.mu.RUnlock(); v, ok := m.values[key]; return v, ok }
func (m *Map[V]) Get(key string) V { v, _ := m.Load(key); return v }
func (m *Map[V]) Set(key string, v V) { m.mu.Lock(); defer m.mu.Unlock(); m.values[key] = v }
func (m *Map[V]) Delete(key string) { m.mu.Lock(); defer m.mu.Unlock(); delete(m.values,key) }
func (m *Map[V]) LoadOrStore(key string, v V) (V, bool) { m.mu.Lock(); defer m.mu.Unlock(); if old, ok := m.values[key]; ok { return old,true }; m.values[key]=v; return v,false }
func (m *Map[V]) CompareAndDelete(key string, want V) bool { m.mu.Lock(); defer m.mu.Unlock(); if old,ok:=m.values[key]; ok && old==want { delete(m.values,key); return true }; return false }

// Lifecycle broadcasts cancellation to every worker of exactly one client;
// Finished is distinct from Done so a replacement can wait for old cleanup.
type Lifecycle struct {
	done chan struct{}
	finished chan struct{}
	stopOnce sync.Once
	finishOnce sync.Once
}
func NewLifecycle() *Lifecycle { return &Lifecycle{done:make(chan struct{}),finished:make(chan struct{})} }
func (l *Lifecycle) Stop() { l.stopOnce.Do(func(){close(l.done)}) }
func (l *Lifecycle) Done() <-chan struct{} { return l.done }
func (l *Lifecycle) Finished() <-chan struct{} { return l.finished }
func (l *Lifecycle) Finish() { l.finishOnce.Do(func(){close(l.finished)}) }
func (l *Lifecycle) Stopped() bool { select { case <-l.done: return true; default: return false } }

// Only known transient reasons may be recovered automatically. Never revive a
// manually disconnected, logged-out, banned, replaced, or unpaired session.
func CanRecover(jid, reason string) bool {
	if jid == "" { return false }
	switch reason {
	case "", "Reconnecting", "Disconnected emitted because the websocket is closed by the server.", "Reconnect retry limit reached":
		return true
	default:
		return false
	}
}
