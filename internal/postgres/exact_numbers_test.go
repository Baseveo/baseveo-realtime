package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/baseveo/baseveo-realtime/internal/changes"
)

// payments holds every kind of exact number next to types that stay JSON numbers.
var payments = changes.TableInfo{
	Name: "payments",
	Columns: map[string]string{
		"id": "bigint", "amount": "numeric(14,2)", "splits": "numeric[]", "price": "money_amount", "ratio": "double precision",
	},
	ExactTypes: map[string]string{"id": "bigint", "amount": "numeric", "splits": "numeric[]", "price": "numeric"},
	Key:        []string{"id"},
}

func TestTheRowIsReadWithExactNumbersAsText(t *testing.T) {
	tests := []struct {
		name     string
		table    changes.TableInfo
		expected string
	}{
		{
			name:     "a table without exact numbers is read whole",
			table:    changes.TableInfo{Name: "notes", Columns: map[string]string{"id": "integer", "title": "text"}},
			expected: `SELECT to_jsonb(row_found) FROM "public"."notes" AS row_found WHERE "row_found"."id" = $1`,
		},
		{
			name:  "exact numbers, through domains and arrays, are read as text",
			table: payments,
			expected: `SELECT to_jsonb(exact_row) FROM (SELECT CAST("row_found"."amount" AS text) AS "amount", CAST("row_found"."id" AS text) AS "id", ` +
				`CAST("row_found"."price" AS text) AS "price", "row_found"."ratio", CAST("row_found"."splits" AS text[]) AS "splits" ` +
				`FROM "public"."payments" AS row_found WHERE "row_found"."id" = $1) AS exact_row`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statement := rowStatement(`"public"."`+test.table.Name+`"`, test.table, `"row_found"."id" = $1`)

			assert.Equal(t, test.expected, statement)
		})
	}
}

func TestTheKeyWritesExactNumbersAsText(t *testing.T) {
	tests := []struct {
		name     string
		table    changes.TableInfo
		column   string
		expected string
	}{
		{name: "a bigint key", table: payments, column: "id", expected: `$1::text, CAST(CAST($2::text AS bigint) AS text)`},
		{name: "a numeric key", table: payments, column: "amount", expected: `$1::text, CAST(CAST($2::text AS numeric(14,2)) AS text)`},
		{
			name:     "an integer key stays a number",
			table:    changes.TableInfo{Columns: map[string]string{"id": "integer"}},
			column:   "id",
			expected: `$1::text, CAST($2::text AS integer)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pair := keyPair(test.table, test.column, 2)

			assert.Equal(t, test.expected, pair)
		})
	}
}
