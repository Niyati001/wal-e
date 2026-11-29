package wal_e

import "testing"

func recoveringHook() func() func() {
	return func() func() { return func() { _ = recover() } }
}

// An unknown message type panics inside processCopyData; the configured
// RecoverFromPanic hook should absorb it.
func TestProcessCopyDataRecoversFromPanic(t *testing.T) {
	wc := &WALController{RecoverFromPanic: recoveringHook()}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped processCopyData: %v", r)
		}
	}()
	if got := wc.processCopyData([]byte{0xFF}); got != nil {
		t.Fatalf("expected nil, got %+v", got)
	}
}

// Without a RecoverFromPanic hook, a valid keepalive must not panic.
func TestProcessCopyDataWithoutRecoverHook(t *testing.T) {
	wc := &WALController{}
	keepalive := []byte{'k', 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic with nil RecoverFromPanic: %v", r)
		}
	}()
	wc.processCopyData(keepalive)
	if wc.GetLastLSN() != 1 {
		t.Fatalf("lastLSN = %v, want 1", wc.GetLastLSN())
	}
}
