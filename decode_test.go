package wal_e

import (
	"testing"

	"github.com/jackc/pglogrepl"
)

func newDecodeController() *WALController {
	return &WALController{
		relationCache: map[uint32]RelationData{
			1: {
				Relation:    "users",
				Columns:     []string{"name"},
				ColumnTypes: map[string]uint32{"name": 25}, // text
			},
		},
	}
}

func tuple(dataType uint8, data string) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{
		ColumnNum: 1,
		Columns:   []*pglogrepl.TupleDataColumn{{DataType: dataType, Data: []byte(data)}},
	}
}

var walEnd = pglogrepl.XLogData{ServerWALEnd: 5}

func TestInsertDistinguishesEmptyStringFromNull(t *testing.T) {
	tests := []struct {
		name string
		in   *pglogrepl.TupleData
		want any
	}{
		{"NULL", tuple('n', ""), nil},
		{"empty string", tuple('t', ""), ""},
		{"non-empty string", tuple('t', "abc"), "abc"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wc := newDecodeController()
			w := wc.processInsertMessage(&pglogrepl.InsertMessage{RelationID: 1, Tuple: tc.in}, walEnd)
			if got := w.TableAction.Values["name"]; got != tc.want {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestUpdateEmptyStringIsNotNull(t *testing.T) {
	wc := newDecodeController()
	w := wc.processUpdateMessage(&pglogrepl.UpdateMessage{
		RelationID: 1,
		NewTuple:   tuple('t', ""),
		OldTuple:   tuple('t', ""),
	}, walEnd)
	if got := w.TableAction.Values["name"]; got != "" {
		t.Fatalf("new value = %#v, want empty string", got)
	}
	if got := w.TableAction.OldValues["name"]; got != "" {
		t.Fatalf("old value = %#v, want empty string", got)
	}
}

func TestDeleteEmptyStringIsNotNull(t *testing.T) {
	wc := newDecodeController()
	w := wc.processDeleteMessage(&pglogrepl.DeleteMessage{RelationID: 1, OldTuple: tuple('t', "")}, walEnd)
	if got := w.TableAction.OldValues["name"]; got != "" {
		t.Fatalf("old value = %#v, want empty string", got)
	}
}
