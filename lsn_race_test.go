package wal_e

import (
	"encoding/binary"
	"sync"
	"testing"

	"github.com/jackc/pglogrepl"
)

// keepaliveMsg builds a PrimaryKeepaliveMessage with ReplyRequested=false,
// so processCopyData never touches the (nil) replication connection.
func keepaliveMsg(walEnd uint64) []byte {
	b := make([]byte, 18)
	b[0] = pglogrepl.PrimaryKeepaliveMessageByteID
	binary.BigEndian.PutUint64(b[1:9], walEnd)
	return b
}

func TestLastLSNConcurrentAccess(t *testing.T) {
	wc := &WALController{
		RecoverFromPanic: func() func() { return func() {} },
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				_ = wc.GetLastLSN()
			}
		}
	}()

	for i := uint64(1); i <= 1000; i++ {
		wc.processCopyData(keepaliveMsg(i))
	}
	close(done)
	wg.Wait()

	if got := wc.GetLastLSN(); got != pglogrepl.LSN(1000) {
		t.Fatalf("lastLSN = %v, want 1000", got)
	}
}
