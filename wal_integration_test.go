//go:build integration

package wal_e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func resetSlot(ctx context.Context, conn *pgx.Conn) {
	// Terminate any backend still holding the slot, then drop it. Best effort.
	_, _ = conn.Exec(ctx, `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'wale_it_slot' AND active_pid IS NOT NULL`)
	time.Sleep(300 * time.Millisecond)
	_, _ = conn.Exec(ctx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'wale_it_slot'`)
}

func TestReplicationEndToEnd(t *testing.T) {
	uri := os.Getenv("WALE_TEST_DB_URI")
	if uri == "" {
		t.Skip("WALE_TEST_DB_URI not set")
	}
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)

	resetSlot(ctx, admin)
	for _, stmt := range []string{
		`DROP PUBLICATION IF EXISTS wale_it_pub`,
		`DROP TABLE IF EXISTS wale_it`,
		`CREATE TABLE wale_it (id int PRIMARY KEY, name text, bio text)`,
		`CREATE PUBLICATION wale_it_pub FOR TABLE wale_it`,
		`SELECT pg_create_logical_replication_slot('wale_it_slot', 'pgoutput')`,
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}
	t.Cleanup(func() { resetSlot(ctx, admin) })

	wc, err := NewWalConsumer(ctx, uri, &Config{
		Publications:          "wale_it_pub",
		ReplicationSlot:       "wale_it_slot",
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

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { _ = wc.Consume(&wg) }()
	events := wc.GetLogReceivceChannel()

	for _, stmt := range []string{
		`INSERT INTO wale_it VALUES (1, 'alice', NULL)`,
		`INSERT INTO wale_it VALUES (2, '', 'x')`,
		`UPDATE wale_it SET name = 'alicia' WHERE id = 1`,
		`DELETE FROM wale_it WHERE id = 2`,
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}

	var got []*TableAction
	deadline := time.After(15 * time.Second)
	for len(got) < 4 {
		select {
		case l, ok := <-events:
			if !ok {
				t.Fatalf("log channel closed early after %d actions", len(got))
			}
			if l != nil && l.Wal != nil && l.Wal.TableAction != nil {
				got = append(got, l.Wal.TableAction)
			}
		case <-deadline:
			t.Fatalf("timed out waiting for events, got %d of 4", len(got))
		}
	}

	if got[0].Operation != Insert || got[0].Values["name"] != "alice" || got[0].Values["bio"] != nil {
		t.Errorf("insert 1 wrong: %+v", got[0])
	}
	if got[1].Operation != Insert || got[1].Values["name"] != "" || got[1].Values["bio"] != "x" {
		t.Errorf("insert 2 should keep '' distinct from NULL: %+v", got[1])
	}
	if got[2].Operation != Update || got[2].Values["name"] != "alicia" {
		t.Errorf("update wrong: %+v", got[2])
	}
	if got[3].Operation != Delete || fmt.Sprint(got[3].OldValues["id"]) != "2" {
		t.Errorf("delete wrong: %+v", got[3])
	}

	// Shutdown: Consume must return and the channel must end up closed, no panic.
	wc.StopConsumer()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Consume did not return after StopConsumer")
	}
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-time.After(5 * time.Second):
			t.Fatal("log channel was not closed after Consume returned")
		}
	}
}
