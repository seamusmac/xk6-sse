package sse

// Adapted from github.com/mstoykov/k6-taskqueue-lib v0.1.3 (taskqueue/queuer.go),
// Copyright Mihail Stoykov, Apache License 2.0. This is the same queue k6 uses for
// its own k6/websockets and k6/experimental/streams modules; k6 keeps its copy in an
// internal package, so it is copied here rather than pulling in the original module,
// which still depends on go.k6.io/k6 v0.x.

import (
	"sync"
)

// taskQueue queues any number of callbacks onto the k6 event loop, from any goroutine.
//
// vu.RegisterCallback() must be called on the event loop and its result used exactly
// once. taskQueue keeps exactly one callback registered at all times while open, which
// both keeps the iteration alive and lets background goroutines queue work. It must be
// closed, or the iteration never ends.
type taskQueue struct {
	callback         func(task)
	registerCallback func() func(task)
	queue            []task
	m                sync.Mutex
	closed           bool
}

// task is a function run on the event loop. A non-nil error aborts the iteration.
type task func() error

// newTaskQueue must be called on the event loop.
func newTaskQueue(registerCallback func() func(func() error)) *taskQueue {
	internal := func() func(task) {
		f := registerCallback()
		return func(t task) {
			f(t)
		}
	}
	return &taskQueue{
		callback:         internal(),
		registerCallback: internal,
	}
}

// Close stops the queue, letting the event loop finish. Tasks queued before Close still run.
func (tq *taskQueue) Close() {
	tq.m.Lock()
	defer tq.m.Unlock()
	if tq.closed {
		return
	}
	if tq.callback == nil { // something is already queued, close after it
		tq.queue = append(tq.queue, func() error {
			tq.Close()
			return nil
		})
		return
	}

	tq.closed = true
	tq.callback(func() error { return nil })
}

// Queue the provided function for execution on the event loop.
// Tasks queued after Close are silently dropped.
func (tq *taskQueue) Queue(t task) {
	tq.m.Lock()
	defer tq.m.Unlock()
	if tq.closed {
		return
	}
	if tq.callback == nil { // something is already queued
		tq.queue = append(tq.queue, t)
		return
	}
	callback := tq.callback
	tq.callback = nil
	callback(func() error { return tq.innerQueueATask(t) })
}

func (tq *taskQueue) innerQueueATask(t task) error {
	tq.m.Lock()
	if tq.callback == nil && !tq.closed {
		tq.callback = tq.registerCallback() // refresh, we are on the event loop
	}
	if len(tq.queue) != 0 {
		for _, newF := range tq.queue {
			tq.registerCallback()(func() error {
				return tq.innerQueueATask(newF)
			})
		}
		tq.queue = tq.queue[:0]
	}
	tq.m.Unlock() // unlock before running, the task may queue more work
	return t()
}
