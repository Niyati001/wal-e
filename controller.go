package wal_e

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgproto3"
)

func (wc *WALController) AddHandlers(handlers ...Handler) {
	wc.handlers = append(wc.handlers, handlers...)
}

func (wc *WALController) NewLog(ctx context.Context, rawMsg pgproto3.BackendMessage) *Log {
	return &Log{
		Ctx:           ctx,
		handlerIndex:  0,
		walController: wc,
		RawMsg:        rawMsg,
	}
}

func (wc *WALController) GetLastLSN() pglogrepl.LSN {
	return pglogrepl.LSN(wc.lastLSN.Load())
}

func (wc *WALController) InitConsumer() error {
	var strLSN string
	err := wc.masterDbConn.QueryRow(wc.ctx, "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1;", wc.config.ReplicationSlot).Scan(&strLSN)
	if err != nil {
		return err
	}
	lsn, err := pglogrepl.ParseLSN(strLSN)
	if err != nil {
		return err
	}
	wc.lastLSN.Store(uint64(lsn))

	wc.logChan = make(chan *Log, wc.config.MaxLogChanSize)

	// Start replication
	plugins := []string{
		"proto_version '1'",
		"publication_names '" + wc.config.Publications + "'",
	}
	if len(wc.config.ExtraPluginArgs) > 0 {
		plugins = append(plugins, wc.config.ExtraPluginArgs...)
	}
	err = pglogrepl.StartReplication(wc.ctx, wc.replicationConn, wc.config.ReplicationSlot, wc.GetLastLSN(), pglogrepl.StartReplicationOptions{
		PluginArgs: plugins,
	})
	if err != nil {
		return err
	}
	return nil
}

func (wc *WALController) SendStandbyStatusUpdate() error {
	lsn := wc.GetLastLSN()
	err := pglogrepl.SendStandbyStatusUpdate(wc.ctx, wc.replicationConn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: lsn,
		WALFlushPosition: lsn,
		WALApplyPosition: lsn,
	})
	if err != nil {
		wc.ConsumerHealth.SetHealth(false)
		return err
	}
	wc.ConsumerHealth.SetHealth(true)
	return nil
}

func (wc *WALController) SendStatusUpdate(lsn pglogrepl.LSN) error {
	err := pglogrepl.SendStandbyStatusUpdate(wc.ctx, wc.replicationConn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: lsn,
		WALFlushPosition: lsn,
		WALApplyPosition: lsn,
	})
	if err != nil {
		wc.ConsumerHealth.SetHealth(false)
		return err
	}
	wc.ConsumerHealth.SetHealth(true)
	return nil
}

func (wc *WALController) GetReplicationLag(replicaLagMetricFunc func(context.Context, int64)) {
	ticker := time.NewTicker(5 * time.Second)
	for {
		select {
		case <-wc.ctx.Done():
			return
		case <-ticker.C:
			// get server wal write position
			var walWritePos string
			wc.masterDbConn.QueryRow(wc.ctx, "SELECT pg_current_wal_insert_lsn()").Scan(&walWritePos)
			walWriteLSN, err := pglogrepl.ParseLSN(walWritePos)
			if err != nil {
				continue
			}
			var replicationLag = walWriteLSN - wc.GetLastLSN()
			replicaLagMetricFunc(wc.ctx, int64(replicationLag))
		}
	}
}

func (wc *WALController) Consume(wg *sync.WaitGroup) error {
	defer wg.Done()
	defer close(wc.logChan)
	for {
		select {
		case <-wc.ctx.Done():
			wc.ConsumerHealth.Shutdown()
			wc.replicationConn.Close(wc.ctx)
			wc.masterDbConn.Close(wc.ctx)
			return nil
		default:
			newCtx, newCancel := context.WithTimeout(wc.ctx, wc.config.ReceiveMessageTimeout)
			rawMsg, err := wc.replicationConn.ReceiveMessage(newCtx)
			newCancel()
			if err != nil {
				wc.ConsumerHealth.SetHealth(false)
				return err
			}
			rawLog := wc.NewLog(newCtx, rawMsg)
			log := wc.processWalLog(rawLog)
			if log != nil && !wc.emit(log) {
				return nil
			}
		}
	}
}

func (wc *WALController) GetLogReceivceChannel() <-chan *Log {
	return wc.logChan
}

func (wc *WALController) StopConsumer() {
	wc.cancel()
}

func (wc *WALController) SendPeriodicStandbyStatusUpdate() {
	ticker := time.NewTicker(10 * time.Second)
	for {
		select {
		case <-wc.ctx.Done():
			return
		case <-ticker.C:
			wc.SendStandbyStatusUpdate()
		}
	}
}

func (wc *WALController) processWalLog(log *Log) *Log {
	switch msg := log.RawMsg.(type) {
	case *pgproto3.CopyData:
		walLog := wc.processCopyData(msg.Data)
		if walLog != nil {
			log.Wal = walLog
		} else {
			return nil
		}
		wc.ConsumerHealth.SetHealth(true)
		return log
	case *pgproto3.ErrorResponse:
		fmt.Printf("This is error, %+v\n", msg)
	default:
		fmt.Printf("Unknown message type, %+v\n", msg)
	}
	return log
}

// emit hands a log to the consumer; false means the controller was stopped first.
func (wc *WALController) emit(l *Log) bool {
	select {
	case wc.logChan <- l:
		return true
	case <-wc.ctx.Done():
		return false
	}
}
