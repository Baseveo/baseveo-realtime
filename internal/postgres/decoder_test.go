package postgres

import (
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/changes"
)

var (
	commitTime = time.Date(2026, 12, 4, 10, 0, 1, 0, time.UTC)
	notes      = &pglogrepl.RelationMessage{
		RelationID:   1,
		Namespace:    "public",
		RelationName: "notes",
		Columns:      []*pglogrepl.RelationMessageColumn{{Flags: 1, Name: "id"}, {Name: "title"}, {Name: "body"}},
	}
	secrets = &pglogrepl.RelationMessage{
		RelationID:   2,
		Namespace:    "auth",
		RelationName: "users",
		Columns:      []*pglogrepl.RelationMessageColumn{{Flags: 1, Name: "id"}},
	}
)

func text(value string) *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Data: []byte(value)}
}

func null() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
}

func unchanged() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
}

func tuple(columns ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{Columns: columns}
}

// feed sends messages to a decoder of the public schema and returns what the last one released.
func feed(t *testing.T, messages ...pglogrepl.Message) committed {
	t.Helper()
	decoder := newDecoder("public")
	var released committed
	for _, message := range messages {
		var err error
		released, err = decoder.handle(message)
		require.NoError(t, err)
	}
	return released
}

func TestACommitReleasesTheTransactionChanges(t *testing.T) {
	tests := []struct {
		name   string
		change pglogrepl.Message
		want   changes.Change
	}{
		{
			name:   "insert",
			change: &pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple(text("1"), text("hello"), null())},
			want:   changes.Change{Table: "notes", Event: changes.Insert, New: map[string]string{"id": "1", "title": "hello"}, CommitTime: commitTime},
		},
		{
			name:   "update keeping its key",
			change: &pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple(text("1"), text("bye"), unchanged())},
			want:   changes.Change{Table: "notes", Event: changes.Update, New: map[string]string{"id": "1", "title": "bye"}, CommitTime: commitTime},
		},
		{
			name:   "update changing its key",
			change: &pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey, OldTuple: tuple(text("1"), null(), null()), NewTuple: tuple(text("2"), text("bye"), null())},
			want:   changes.Change{Table: "notes", Event: changes.Update, New: map[string]string{"id": "2", "title": "bye"}, Old: map[string]string{"id": "1"}, CommitTime: commitTime},
		},
		{
			name:   "delete",
			change: &pglogrepl.DeleteMessage{RelationID: 1, OldTupleType: 'K', OldTuple: tuple(text("1"), null(), null())},
			want:   changes.Change{Table: "notes", Event: changes.Delete, Old: map[string]string{"id": "1"}, CommitTime: commitTime},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			released := feed(t, &pglogrepl.BeginMessage{}, notes, test.change, &pglogrepl.CommitMessage{CommitTime: commitTime})

			assert.Equal(t, committed{changes: []changes.Change{test.want}}, released)
		})
	}
}

func TestChangesWaitForTheirCommit(t *testing.T) {
	released := feed(t, &pglogrepl.BeginMessage{}, notes, &pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple(text("1"), null(), null())})

	assert.Empty(t, released.changes)
}

func TestChangesOutsideTheExposedSchemaAreIgnored(t *testing.T) {
	released := feed(t,
		&pglogrepl.BeginMessage{},
		secrets,
		&pglogrepl.InsertMessage{RelationID: 2, Tuple: tuple(text("1"))},
		&pglogrepl.CommitMessage{CommitTime: commitTime},
	)

	assert.Empty(t, released.changes)
}

func TestAChangeToAnUndescribedRelationIsAnError(t *testing.T) {
	decoder := newDecoder("public")

	_, err := decoder.handle(&pglogrepl.InsertMessage{RelationID: 9, Tuple: tuple(text("1"))})

	assert.ErrorContains(t, err, "undescribed relation 9")
}
