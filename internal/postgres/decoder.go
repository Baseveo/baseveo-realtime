package postgres

import (
	"fmt"

	"github.com/jackc/pglogrepl"

	"github.com/baseveo/baseveo-realtime/internal/changes"
)

// maxPendingChanges bounds the changes of one transaction held until its commit. A bigger
// transaction, such as a bulk import, is not worth streaming row by row: the rest is dropped.
const maxPendingChanges = 10_000

// decoder turns pgoutput messages into committed changes of the exposed schema.
type decoder struct {
	schema    string
	relations map[uint32]*pglogrepl.RelationMessage
	pending   []changes.Change
	dropped   int
}

func newDecoder(schema string) *decoder {
	return &decoder{schema: schema, relations: map[uint32]*pglogrepl.RelationMessage{}}
}

// committed is a transaction's changes, released at its commit.
type committed struct {
	changes []changes.Change
	// dropped counts the changes left out because the transaction was too big.
	dropped int
}

// handle reads one message. Changes are held until their transaction commits, so a rolled
// back transaction never reaches anyone; the commit returns them with the commit time.
func (decoder *decoder) handle(message pglogrepl.Message) (committed, error) {
	switch message := message.(type) {
	case *pglogrepl.BeginMessage:
		decoder.pending, decoder.dropped = nil, 0
	case *pglogrepl.RelationMessage:
		decoder.relations[message.RelationID] = message
	case *pglogrepl.InsertMessage:
		return committed{}, decoder.hold(message.RelationID, changes.Insert, message.Tuple, nil)
	case *pglogrepl.UpdateMessage:
		return committed{}, decoder.hold(message.RelationID, changes.Update, message.NewTuple, message.OldTuple)
	case *pglogrepl.DeleteMessage:
		return committed{}, decoder.hold(message.RelationID, changes.Delete, nil, message.OldTuple)
	case *pglogrepl.CommitMessage:
		released := committed{changes: decoder.pending, dropped: decoder.dropped}
		for index := range released.changes {
			released.changes[index].CommitTime = message.CommitTime
		}
		decoder.pending, decoder.dropped = nil, 0
		return released, nil
	}
	return committed{}, nil
}

func (decoder *decoder) hold(relationID uint32, event changes.Event, newTuple, oldTuple *pglogrepl.TupleData) error {
	relation, known := decoder.relations[relationID]
	if !known {
		// Postgres describes a relation before its first change on a connection.
		return fmt.Errorf("change to undescribed relation %d", relationID)
	}
	if relation.Namespace != decoder.schema {
		return nil
	}
	if len(decoder.pending) >= maxPendingChanges {
		decoder.dropped++
		return nil
	}
	decoder.pending = append(decoder.pending, changes.Change{
		Table: relation.RelationName,
		Event: event,
		New:   values(relation, newTuple),
		Old:   values(relation, oldTuple),
	})
	return nil
}

// values maps column names to their text values. NULLs and unchanged large values, which the
// stream does not carry, are left out.
func values(relation *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) map[string]string {
	if tuple == nil {
		return nil
	}
	found := make(map[string]string, len(tuple.Columns))
	for index, column := range tuple.Columns {
		if index >= len(relation.Columns) || column.DataType != pglogrepl.TupleDataTypeText {
			continue
		}
		found[relation.Columns[index].Name] = string(column.Data)
	}
	return found
}
