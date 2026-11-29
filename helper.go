package wal_e

import (
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
)

func (wc *WALController) processCopyData(msgData []byte) *Wal {
	if wc.RecoverFromPanic != nil {
		defer wc.RecoverFromPanic()()
	}
	// Parse the message
	switch msgData[0] {
	case pglogrepl.XLogDataByteID:
		xld, err := pglogrepl.ParseXLogData(msgData[1:])
		if err != nil {
			// wc.logger.Fatalf("Failed to parse XLogData: %v", err)
			panic(err)
		}
		logicalMsg, err := pglogrepl.Parse(xld.WALData)
		if err != nil {
			// wc.logger.Fatalf("Failed to parse logical message: %v", err)
			panic(err)
		}
		switch msg := logicalMsg.(type) {
		case *pglogrepl.RelationMessage:
			wc.processRelationMessage(msg)
		case *pglogrepl.InsertMessage:
			return wc.processInsertMessage(msg, xld)
		case *pglogrepl.UpdateMessage:
			return wc.processUpdateMessage(msg, xld)
		case *pglogrepl.DeleteMessage:
			return wc.processDeleteMessage(msg, xld)
		case *pglogrepl.LogicalDecodingMessage:
			return wc.processLogicalMessage(msg, xld)
		}
		wc.lastLSN.Store(uint64(xld.ServerWALEnd))
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msgData[1:])
		if err != nil {
			// wc.logger.Fatalf("Failed to parse PrimaryKeepaliveMessage: %v", err)
			panic(err)
		}
		if pkm.ReplyRequested && time.Now().After(wc.lastEmptyBatchPkmSentTime.Add(10*time.Second)) {
			wc.lastEmptyBatchPkmSentTime = time.Now()
			wc.SendStandbyStatusUpdate()
		}
		wc.lastLSN.Store(uint64(pkm.ServerWALEnd))
	default:
		// wc.logger.Fatalf("Unknown message type: %v", msgData[0])
		panic(fmt.Errorf("Unknown message type: %v", msgData[0]))
	}
	return nil
}

func processOID(oid uint32, data []byte) (any, error) {
	convertFunc, ok := OidMap[oid]
	if !ok {
		return string(data), nil
	}

	return convertFunc(data)
}

func (wc *WALController) processRelationMessage(msg *pglogrepl.RelationMessage) {
	columns := make([]string, len(msg.Columns))
	columnType := make(map[string]uint32)
	for i, col := range msg.Columns {
		columns[i] = col.Name
		columnType[col.Name] = col.DataType
	}
	wc.relationCache[msg.RelationID] = RelationData{
		Columns:     columns,
		Relation:    msg.RelationName,
		ColumnTypes: columnType,
	}
}

func (wc *WALController) processInsertMessage(msg *pglogrepl.InsertMessage, walData pglogrepl.XLogData) *Wal {
	relationColumns := wc.relationCache[msg.RelationID].Columns
	var tableAction = TableAction{
		Values: make(map[string]any),
	}
	for i := range len(relationColumns) {
		oid := wc.relationCache[msg.RelationID].ColumnTypes[relationColumns[i]]
		processedValue, err := decodeColumn(oid, msg.Tuple.Columns[i])
		if err != nil {
			fmt.Println(err)
		}
		tableAction.Values[relationColumns[i]] = processedValue
	}
	tableAction.Operation = Insert
	tableAction.TableName = Table(wc.relationCache[msg.RelationID].Relation)
	return &Wal{
		TableAction: &tableAction,
		LSN:         walData.ServerWALEnd,
	}
}

func (wc *WALController) processUpdateMessage(msg *pglogrepl.UpdateMessage, walData pglogrepl.XLogData) *Wal {
	relationColumns := wc.relationCache[msg.RelationID].Columns
	var tableAction = &TableAction{
		Values:    make(map[string]any),
		OldValues: make(map[string]any),
	}
	for i := range len(relationColumns) {
		oid := wc.relationCache[msg.RelationID].ColumnTypes[relationColumns[i]]
		processedValue, err := decodeColumn(oid, msg.NewTuple.Columns[i])
		if err != nil {
			fmt.Println(err)
		}
		tableAction.Values[relationColumns[i]] = processedValue
	}
	if msg.OldTuple != nil {
		for i := range len(relationColumns) {
			oid := wc.relationCache[msg.RelationID].ColumnTypes[relationColumns[i]]
			processedValue, err := decodeColumn(oid, msg.OldTuple.Columns[i])
			if err != nil {
				fmt.Println(err)
			}
			tableAction.OldValues[relationColumns[i]] = processedValue
		}
	}
	tableAction.Operation = Update
	tableAction.TableName = Table(wc.relationCache[msg.RelationID].Relation)
	return &Wal{
		TableAction: tableAction,
		LSN:         walData.ServerWALEnd,
	}
}

func (wc *WALController) processDeleteMessage(msg *pglogrepl.DeleteMessage, walData pglogrepl.XLogData) *Wal {
	relationColumns := wc.relationCache[msg.RelationID].Columns
	var tableAction = &TableAction{
		Values:    make(map[string]any),
		OldValues: make(map[string]any),
	}
	for i := range len(relationColumns) {
		oid := wc.relationCache[msg.RelationID].ColumnTypes[relationColumns[i]]
		processedValue, err := decodeColumn(oid, msg.OldTuple.Columns[i])
		if err != nil {
			fmt.Println(err)
		}
		tableAction.Values[relationColumns[i]] = processedValue
	}
	for i := range len(relationColumns) {
		oid := wc.relationCache[msg.RelationID].ColumnTypes[relationColumns[i]]
		processedValue, err := decodeColumn(oid, msg.OldTuple.Columns[i])
		if err != nil {
			fmt.Println(err)
		}
		tableAction.OldValues[relationColumns[i]] = processedValue
	}
	tableAction.Operation = Delete
	tableAction.TableName = Table(wc.relationCache[msg.RelationID].Relation)
	return &Wal{
		TableAction: tableAction,
		LSN:         walData.ServerWALEnd,
	}
}

func (wc *WALController) processLogicalMessage(msg *pglogrepl.LogicalDecodingMessage, walData pglogrepl.XLogData) *Wal {
	var logicalMessage = &LogicalMessage{
		Prefix:  msg.Prefix,
		Content: msg.Content,
	}
	return &Wal{
		LogicalMessage: logicalMessage,
		LSN:            walData.ServerWALEnd,
	}
}

// decodeColumn converts one pgoutput tuple column. A NULL column ('n') is nil,
// but a non-NULL column with zero-length data (e.g. an empty string) is decoded
// normally so it is not confused with NULL.
// Unchanged TOAST columns ('u') are still reported as nil; see issue #3.
func decodeColumn(oid uint32, col *pglogrepl.TupleDataColumn) (any, error) {
	switch col.DataType {
	case 'n', 'u':
		return nil, nil
	}
	return processOID(oid, col.Data)
}
