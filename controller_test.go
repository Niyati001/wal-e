package wal_e

import (
	"context"
	"sync"
	"testing"
	"time"
)

func newTestController(buf int) *WALController {
	ctx, cancel := context.WithCancel(context.Background())
	return &WALController{ctx: ctx, cancel: cancel, logChan: make(chan *Log, buf)}
}

// StopConsumer must only cancel; closing logChan is Consume's job.
func TestStopConsumerDoesNotCloseLogChannel(t *testing.T) {
	wc := newTestController(1)
	wc.StopConsumer()

	select {
	case <-wc.ctx.Done():
	default:
		t.Fatal("context not cancelled")
	}

	select {
	case _, ok := <-wc.logChan:
		if !ok {
			t.Fatal("StopConsumer closed logChan")
		}
	default:
	}
}

// A blocked send must give up once the controller is stopped.
func TestEmitUnblocksOnStop(t *testing.T) {
	wc := newTestController(0) // unbuffered, no reader: emit blocks
	done := make(chan bool, 1)
	go func() { done <- wc.emit(&Log{}) }()

	time.Sleep(20 * time.Millisecond)
	wc.StopConsumer()

	select {
	case ok := <-done:
		if ok {
			t.Fatal("emit reported success after stop")
		}
	case <-time.After(time.Second):
		t.Fatal("emit did not unblock after StopConsumer")
	}
}

// Regression test: stopping while senders are active must not panic.
// With the old close-then-cancel StopConsumer this panics with
// "send on closed channel".
func TestStopWhileSendingDoesNotPanic(t *testing.T) {
	for i := 0; i < 500; i++ {
		wc := newTestController(1)
		var wg sync.WaitGroup
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for wc.emit(&Log{}) {
				}
			}()
		}
		wc.StopConsumer()
		wg.Wait()
	}
}
