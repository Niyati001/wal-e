//go:build integration

package wal_e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

const (
	rsSlot  = "wale_rs_slot"
	rsPub   = "wale_rs_pub"
	rsTable = "wale_rs"
)

type rsConsumer struct {
	wc     *WALController
	wg     *sync.WaitGroup
	events <-chan *Log
}

func rsAdmin(t *testing.T) (context.Context, *pgx.Conn, string) {
	t.Helper()
	uri := os.Getenv("WALE_TEST_DB_URI")
	if uri == "" {
		t.Skip("WALE_TEST_DB_URI not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(ctx) })
	return ctx, admin, uri
}

func rsReset(ctx context.Context, conn *pgx.Conn) {
	_, _ = conn.Exec(ctx, `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active_pid IS NOT NULL`, rsSlot)
	time.Sleep(300 * time.Millisecond)
	_, _ = conn.Exec(ctx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1`, rsSlot)
}

func rsSetup(ctx context.Context, t *testing.T, conn *pgx.Conn) {
	t.Helper()
	rsReset(ctx, conn)
	for _, stmt := range []string{
		`DROP PUBLICATION IF EXISTS ` + rsPub,
		`DROP TABLE IF EXISTS ` + rsTable,
		`CREATE TABLE ` + rsTable + ` (id int PRIMARY KEY, name text)`,
		`CREATE PUBLICATION ` + rsPub + ` FOR TABLE ` + rsTable,
		`SELECT pg_create_logical_replication_slot('` + rsSlot + `', 'pgoutput')`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}
	t.Cleanup(func() { rsReset(ctx, conn) })
}

func rsStart(ctx context.Context, t *testing.T, uri string) *rsConsumer {
	t.Helper()
	wc, err := NewWalConsumer(ctx, uri, &Config{
		Publications:          rsPub,
		ReplicationSlot:       rsSlot,
		ReceiveMessageTimeout: 2 * time.Second,
		MaxLogChanSize:        100,
	})
	if err != nil {
		t.Fatal(err)
	}
	wc.RecoverFromPanic = func() func() { return func() { _ = recover() } }
	if err := wc.InitConsumer(); err != nil {
		t.Fatal(err)
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() { _ = wc.Consume(wg) }()
	return &rsConsumer{wc: wc, wg: wg, events: wc.GetLogReceivceChannel()}
}

func (c *rsConsumer) stop(ctx context.Context, t *testing.T) {
	t.Helper()
	c.wc.StopConsumer()
	done := make(chan struct{})
	go func() { c.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Consume did not return after StopConsumer")
	}
	// Consume doesn't close its connections; close them so the slot is
	// released for the next consumer.
	_ = c.wc.replicationConn.Close(ctx)
	_ = c.wc.masterDbConn.Close(ctx)
}

// rsNext returns the next table action, or nil on timeout / closed channel.
func rsNext(c *rsConsumer, within time.Duration) *TableAction {
	deadline := time.After(within)
	for {
		select {
		case l, ok := <-c.events:
			if !ok {
				return nil
			}
			if l != nil && l.Wal != nil && l.Wal.TableAction != nil {
				return l.Wal.TableAction
			}
		case <-deadline:
			return nil
		}
	}
}

func rsWaitConfirmed(ctx context.Context, t *testing.T, admin *pgx.Conn, want pglogrepl.LSN) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var s string
		err := admin.QueryRow(ctx, `SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1`, rsSlot).Scan(&s)
		if err == nil {
			if got, perr := pglogrepl.ParseLSN(s); perr == nil && got >= want {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("slot confirmed_flush_lsn did not reach %v", want)
}

func rsInsert(ctx context.Context, t *testing.T, admin *pgx.Conn, id int) {
	t.Helper()
	if _, err := admin.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'row')`, rsTable, id)); err != nil {
		t.Fatal(err)
	}
}

// Handled events are acknowledged, the consumer restarts, and the restarted
// consumer sees exactly the change made while it was down: no loss, no duplicates.
func TestRestartResumesWithoutLossOrDuplicates(t *testing.T) {
	ctx, admin, uri := rsAdmin(t)
	rsSetup(ctx, t, admin)

	c1 := rsStart(ctx, t, uri)
	rsInsert(ctx, t, admin, 1)
	rsInsert(ctx, t, admin, 2)
	for _, want := range []string{"1", "2"} {
		a := rsNext(c1, 10*time.Second)
		if a == nil || fmt.Sprint(a.Values["id"]) != want {
			t.Fatalf("first run: want id %s, got %+v", want, a)
		}
	}
	// Both events are handled. Give the consumer a moment to process the
	// trailing commit message so the acknowledged position covers it.
	time.Sleep(500 * time.Millisecond)
	acked := c1.wc.GetLastLSN()
	if err := c1.wc.SendStandbyStatusUpdate(); err != nil {
		t.Fatal(err)
	}
	rsWaitConfirmed(ctx, t, admin, acked)
	c1.stop(ctx, t)

	rsInsert(ctx, t, admin, 3) // made while no consumer is running

	c2 := rsStart(ctx, t, uri)
	a := rsNext(c2, 10*time.Second)
	if a == nil || fmt.Sprint(a.Values["id"]) != "3" {
		t.Fatalf("after restart: want id 3 first, got %+v", a)
	}
	if extra := rsNext(c2, 2*time.Second); extra != nil {
		t.Fatalf("unexpected extra event after restart: %+v", extra)
	}
	c2.stop(ctx, t)
}
