// Package changes delivers row changes to the WebSocket clients subscribed to them. A change is
// sent to a subscriber only if Postgres shows them the changed row, as their own role: row
// level security decides, as it does for the rest API.
package changes

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/baseveo/baseveo-go/callerrole"
)

// Event is the kind of a change.
type Event string

// Kinds of changes, and the subscription value that accepts all of them.
const (
	Insert   Event = "INSERT"
	Update   Event = "UPDATE"
	Delete   Event = "DELETE"
	AnyEvent Event = "*"
)

// ErrTableNotFound reports a table that does not exist in the exposed schema.
var ErrTableNotFound = errors.New("table not found")

// ErrTokenExpired is wrapped by the error of a TokenVerifier for a genuine token whose lifetime
// is over, so that the client is told to refresh its session rather than to sign in again.
var ErrTokenExpired = errors.New("access token expired")

// Column is a column value as Postgres's text output gives it.
type Column struct {
	Name  string
	Value string
}

// keyOf picks the key columns out of values; false if one is missing.
func keyOf(table TableInfo, values map[string]string) ([]Column, bool) {
	if len(table.Key) == 0 {
		return nil, false
	}
	key := make([]Column, 0, len(table.Key))
	for _, name := range table.Key {
		value, found := values[name]
		if !found {
			return nil, false
		}
		key = append(key, Column{Name: name, Value: value})
	}
	return key, true
}

// Change is one committed row change, read from the replication stream. Values are in
// Postgres's text format; a NULL, or a large value the change left untouched, is absent.
type Change struct {
	Table string
	Event Event
	// New holds the row after an insert or an update.
	New map[string]string
	// Old holds what the stream carries of the row before an update or a delete: the replica
	// identity columns (the primary key by default), or every column with REPLICA IDENTITY FULL.
	Old        map[string]string
	CommitTime time.Time
}

// Subscription asks for the changes of one table.
type Subscription struct {
	ID    string
	Table string
	Event Event
	// Filters must all hold; none keeps every change.
	Filters []Filter
	// filterKey is the same for subscriptions with the same filters.
	filterKey string
}

func (subscription Subscription) accepts(change Change) bool {
	return subscription.Table == change.Table && (subscription.Event == AnyEvent || subscription.Event == change.Event)
}

// TableInfo describes a table of the exposed schema.
type TableInfo struct {
	Name string
	// Columns maps each column name to its type, as format_type writes it, without its length
	// or precision: casting a filter value to numeric(10,2) would round it.
	Columns map[string]string
	// Collations maps each column with a collation of its own to that collation, quoted.
	Collations map[string]string
	// ExactTypes maps each column of exact numbers, read through domains, to numeric or
	// bigint, or numeric[] or bigint[] for their arrays. Their values are sent as JSON
	// strings, which JavaScript cannot round as it rounds numbers.
	ExactTypes map[string]string
	// Key lists the primary key columns, which identify a row.
	Key []string
	// Published reports whether the table is in the realtime publication.
	Published bool
}

// Catalog answers the questions delivery asks Postgres.
type Catalog interface {
	Describe(ctx context.Context, table string) (TableInfo, error)
	// MayRead reports whether role has SELECT on table, before row level security.
	MayRead(ctx context.Context, role, table string) (bool, error)
	// SeesAllRows reports whether row level security hides no row of table from role: the
	// table does not use it, or the role bypasses it.
	SeesAllRows(ctx context.Context, role, table string) (bool, error)
	// Row returns the row with key as caller sees it now, as JSON, if caller sees it and it
	// matches every filter.
	Row(ctx context.Context, caller callerrole.Caller, table TableInfo, key []Column, filters []Filter) (json.RawMessage, bool, error)
	// KeyRecord returns the key as a JSON object with typed values.
	KeyRecord(ctx context.Context, table TableInfo, key []Column) (json.RawMessage, error)
	// CheckFilter reports, before any change, whether caller can compare the column as filter
	// asks. The error wraps ErrFilterValue or ErrFilterType if not.
	CheckFilter(ctx context.Context, caller callerrole.Caller, table TableInfo, filter Filter) error
	// Matches reports whether old, the values of a row read from the stream, matches every
	// filter, compared as the columns' types. A filter on a column missing from old does not match.
	Matches(ctx context.Context, table TableInfo, filters []Filter, old map[string]string) (bool, error)
}

// TokenVerifier checks user access tokens.
type TokenVerifier interface {
	// Verify returns the user a valid token signs in. The error of an expired token wraps
	// ErrTokenExpired.
	Verify(token string) (SignedIn, error)
}
