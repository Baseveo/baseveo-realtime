//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// typedFixture has one column per kind of type a filter may meet, with row 1 filled and row 2
// NULL everywhere but in its key.
const typedFixture = `
	CREATE TYPE realtime_tests.mood AS ENUM ('sad', 'fine', 'happy');
	CREATE DOMAIN realtime_tests.percentage AS integer CHECK (VALUE BETWEEN 0 AND 100);
	CREATE COLLATION realtime_tests.any_case (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
	CREATE TABLE realtime_tests.typed (
		id bigint PRIMARY KEY, price numeric(10,2), code varchar(3), letters char(5), day date, moment timestamptz,
		active boolean, mood realtime_tests.mood, rate realtime_tests.percentage, tags text[], data json,
		name text COLLATE realtime_tests.any_case, title text
	);
	GRANT SELECT ON realtime_tests.typed TO anon;
	INSERT INTO realtime_tests.typed VALUES
		(1, 100.00, 'abc', 'ab', '2026-12-25', '2026-12-25T10:00:00Z', true, 'fine', 50, '{a,b}', '{}', 'Alice', ''),
		(2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`

func filterOf(column string, operator changes.Operator, values ...string) changes.Filter {
	return changes.Filter{Column: column, Operator: operator, Values: values}
}

func TestFiltersCompareAsTheColumnTypeOnRowsAndOldValues(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), typedFixture)
	require.NoError(t, err)
	table, err := catalog.Describe(t.Context(), "typed")
	require.NoError(t, err)
	caller := callerrole.Caller{Role: callerrole.Anonymous}
	old := map[string]string{
		"id": "1", "price": "100.00", "code": "abc", "letters": "ab   ", "day": "2026-12-25", "moment": "2026-12-25 10:00:00+00",
		"active": "t", "mood": "fine", "rate": "50", "tags": "{a,b}", "name": "Alice", "title": "",
	}
	tests := []struct {
		filter changes.Filter
		want   bool
	}{
		{filterOf("price", changes.Equal, "100"), true},
		{filterOf("price", changes.NotEqual, "100"), false},
		{filterOf("price", changes.NotEqual, "99"), true},
		{filterOf("price", changes.GreaterThan, "9"), true}, // as texts, "100" would come before "9"
		{filterOf("price", changes.GreaterThan, "100"), false},
		{filterOf("price", changes.GreaterOrEqual, "100"), true},
		{filterOf("price", changes.GreaterOrEqual, "100.001"), false}, // not rounded to 100.00
		{filterOf("price", changes.LessThan, "100.001"), true},
		{filterOf("price", changes.LessThan, "100"), false},
		{filterOf("price", changes.LessOrEqual, "100"), true},
		{filterOf("price", changes.LessOrEqual, "99"), false},
		{filterOf("price", changes.In, "1", "100"), true},
		{filterOf("price", changes.In, "1", "2"), false},
		{filterOf("code", changes.Equal, "abcd"), false}, // not cut to abc
		{filterOf("letters", changes.Equal, "ab"), true},
		{filterOf("letters", changes.Equal, "a"), false},
		{filterOf("day", changes.LessThan, "2027-01-01"), true},
		{filterOf("moment", changes.Equal, "2026-12-25T11:00:00+01:00"), true},
		{filterOf("active", changes.NotEqual, "false"), true},
		{filterOf("mood", changes.GreaterThan, "sad"), true},
		{filterOf("mood", changes.LessThan, "happy"), true}, // the enum's order, not the alphabet's
		{filterOf("rate", changes.GreaterOrEqual, "50"), true},
		{filterOf("tags", changes.Equal, "{a,b}"), true},
		{filterOf("name", changes.Equal, "ALICE"), true}, // the column's collation ignores case
		{filterOf("name", changes.In, "bob", "aLICE"), true},
		{filterOf("title", changes.Equal, ""), true},
		{filterOf("title", changes.NotEqual, ""), false},
		{filterOf("id", changes.GreaterThan, "0"), true},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%s %s %v", test.filter.Column, test.filter.Operator, test.filter.Values), func(t *testing.T) {
			filters := []changes.Filter{test.filter}

			require.NoError(t, catalog.CheckFilter(t.Context(), caller, table, test.filter))
			_, visible, err := catalog.Row(t.Context(), caller, table, key1, filters)
			require.NoError(t, err)
			matches, err := catalog.Matches(t.Context(), table, filters, old)
			require.NoError(t, err)

			assert.Equal(t, test.want, visible, "row")
			assert.Equal(t, test.want, matches, "old value")
			if test.filter.Column == "id" {
				return
			}
			_, visible, err = catalog.Row(t.Context(), caller, table, []changes.Column{{Name: "id", Value: "2"}}, filters)
			require.NoError(t, err)
			assert.False(t, visible, "NULL in the row")
			matches, err = catalog.Matches(t.Context(), table, filters, map[string]string{"id": "2"})
			require.NoError(t, err)
			assert.False(t, matches, "NULL among the old values")
		})
	}
}

func TestEveryConditionMustHold(t *testing.T) {
	_, _, catalog := setUp(t)
	table, err := catalog.Describe(t.Context(), "notes")
	require.NoError(t, err)
	tests := []struct {
		name    string
		filters []changes.Filter
		want    bool
	}{
		{name: "all hold", filters: []changes.Filter{filterOf("score", changes.GreaterThan, "1"), filterOf("score", changes.LessThan, "2")}, want: true},
		{name: "one fails", filters: []changes.Filter{filterOf("score", changes.GreaterThan, "1"), filterOf("title", changes.Equal, "bye")}, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, visible, err := catalog.Row(t.Context(), alice, table, key1, test.filters)
			require.NoError(t, err)
			matches, err := catalog.Matches(t.Context(), table, test.filters, map[string]string{"score": "1.5", "title": "hello"})
			require.NoError(t, err)

			assert.Equal(t, test.want, visible)
			assert.Equal(t, test.want, matches)
		})
	}
}

func TestCheckFilterRefusesWhatCannotBeCompared(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), typedFixture)
	require.NoError(t, err)
	table, err := catalog.Describe(t.Context(), "typed")
	require.NoError(t, err)
	tests := []struct {
		filter changes.Filter
		want   error
	}{
		{filterOf("id", changes.Equal, "abc"), changes.ErrFilterValue},
		{filterOf("id", changes.LessThan, "1.5"), changes.ErrFilterValue},
		{filterOf("id", changes.GreaterThan, "9223372036854775808"), changes.ErrFilterValue},
		{filterOf("id", changes.Equal, ""), changes.ErrFilterValue},
		{filterOf("id", changes.In, "1", "1", "abc"), changes.ErrFilterValue},
		{filterOf("day", changes.GreaterThan, "2026-02-30"), changes.ErrFilterValue},
		{filterOf("mood", changes.Equal, "angry"), changes.ErrFilterValue},
		{filterOf("rate", changes.GreaterThan, "101"), changes.ErrFilterValue},
		{filterOf("title", changes.Equal, "a\x00b"), changes.ErrFilterValue},
		{filterOf("data", changes.Equal, "{}"), changes.ErrFilterType},
		{filterOf("data", changes.In, "{}"), changes.ErrFilterType},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%s %s %q", test.filter.Column, test.filter.Operator, test.filter.Values), func(t *testing.T) {
			err := catalog.CheckFilter(t.Context(), callerrole.Caller{Role: callerrole.Anonymous}, table, test.filter)

			assert.ErrorIs(t, err, test.want)
		})
	}
}

// client is a session acting for one user, whose messages are read as they are queued.
type client struct {
	*changes.Session
}

func newClient(t testing.TB, hub *changes.Hub, catalog changes.Catalog, caller callerrole.Caller, subscriptions ...string) client {
	t.Helper()
	session := changes.NewSession(changes.SessionOptions{
		Baseline: caller, Catalog: catalog, Now: time.Now, MaxSubscriptions: 100, OutboxSize: 1024,
		Channels: channels.NewRegistry(func() string { return "ref" }), MaxMessagesPerSecond: 1000,
	})
	hub.Add(session)
	for _, subscription := range subscriptions {
		session.Handle(t.Context(), []byte(subscription))
		require.Contains(t, string((<-session.Outbox()).Data), `"subscribed"`, subscription)
	}
	return client{session}
}

// received empties the queue and returns "subscription event key" for each change.
func (client client) received(t *testing.T) []string {
	t.Helper()
	list := []string{}
	for {
		select {
		case raw := <-client.Outbox():
			var decoded message
			require.NoError(t, json.Unmarshal(raw.Data, &decoded))
			row := decoded.Record
			if row == nil {
				row = decoded.OldRecord
			}
			list = append(list, fmt.Sprintf("%s %s %v", decoded.ID, decoded.Event, row["id"]))
		default:
			return list
		}
	}
}

func subscription(id string, filters ...string) string {
	encoded, _ := json.Marshal(map[string]any{"type": "subscribe", "id": id, "table": "notes", "filter": filters})
	return string(encoded)
}

func insertedNote(id, owner string) changes.Change {
	return changes.Change{Table: "notes", Event: changes.Insert, New: map[string]string{"id": id, "owner": owner}}
}

// Two users subscribe with the same filters, among them some that would show a hidden row's
// values if they were checked without the user's rights.
func TestFiltersTellAUserNothingAboutHiddenRows(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), "INSERT INTO realtime_tests.notes (id, owner, title, score) VALUES (2, $1, 'bob', 40)", bobID)
	require.NoError(t, err)
	hub := changes.NewHub(catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	subscriptions := []string{
		subscription("neq", "title=neq.nothing"), subscription("lt", "score=lt.1000"), subscription("lte", "score=lte.1000"),
		subscription("gt", "score=gt.0"), subscription("gte", "score=gte.0"), subscription("in", "score=in.(1.5,40)"),
		subscription("both", "score=gt.0", "id=gt.0"), subscription("other", "score=gt.1000"),
	}
	first := newClient(t, hub, catalog, alice, subscriptions...)
	second := newClient(t, hub, catalog, bob, subscriptions...)
	all := func(event, id string) []string {
		var list []string
		for _, name := range []string{"neq", "lt", "lte", "gt", "gte", "in", "both"} {
			list = append(list, name+" "+event+" "+id)
		}
		return list
	}

	hub.Dispatch(t.Context(), insertedNote("1", aliceID))
	hub.Dispatch(t.Context(), insertedNote("2", bobID))
	assert.ElementsMatch(t, all("INSERT", "1"), first.received(t))
	assert.ElementsMatch(t, all("INSERT", "2"), second.received(t))

	// Alice's note becomes Bob's: she stops receiving it, and is not told that it left.
	_, err = pool.Exec(t.Context(), "UPDATE realtime_tests.notes SET owner = $1 WHERE id = 1", bobID)
	require.NoError(t, err)
	hub.Dispatch(t.Context(), changes.Change{Table: "notes", Event: changes.Update, New: map[string]string{"id": "1"}})
	assert.Empty(t, first.received(t))
	assert.ElementsMatch(t, all("UPDATE", "1"), second.received(t))

	// The old values are in the stream, but match nothing outside the key for either user.
	hub.Dispatch(t.Context(), changes.Change{Table: "notes", Event: changes.Delete, Old: map[string]string{"id": "1", "owner": bobID, "title": "hello", "score": "1.5"}})
	assert.Empty(t, first.received(t))
	assert.Empty(t, second.received(t))

	_, err = pool.Exec(t.Context(), "REVOKE SELECT ON realtime_tests.notes FROM authenticated")
	require.NoError(t, err)
	hub.Dispatch(t.Context(), insertedNote("2", bobID))
	assert.Empty(t, second.received(t))
}

func TestDeletesFollowFiltersOnTheKeyForAUserAndOnAnyColumnForTheService(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), "GRANT SELECT ON realtime_tests.notes TO service_role")
	require.NoError(t, err)
	hub := changes.NewHub(catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
	subscriptions := []string{subscription("near", "id=in.(1,2)"), subscription("far", "id=gt.5"), subscription("score", "id=lt.5", "score=gt.1")}
	user := newClient(t, hub, catalog, alice, subscriptions...)
	service := newClient(t, hub, catalog, callerrole.Caller{Role: callerrole.Service}, subscriptions...)

	hub.Dispatch(t.Context(), changes.Change{Table: "notes", Event: changes.Delete, Old: map[string]string{"id": "1", "score": "1.5"}})

	assert.Equal(t, []string{"near DELETE 1"}, user.received(t))
	assert.ElementsMatch(t, []string{"near DELETE 1", "score DELETE 1"}, service.received(t))
}

func TestFiltersApplyToChangesFromTheStream(t *testing.T) {
	pool, receive := subscribedClient(t,
		`{"type":"subscribe","id":"middle","table":"rates","filter":["code=gt.9","code=lte.100"]}`,
		`{"type":"subscribe","id":"named","table":"rates","filter":"label=in.(\"a,b\",last)"}`,
	)
	_, err := pool.Exec(t.Context(), `INSERT INTO realtime_tests.rates VALUES (9, 'x'), (10, 'y'), (100, 'a,b'), (101, 'last')`)
	require.NoError(t, err)

	received := map[string][]any{}
	for _, change := range receive(4) {
		received[change.ID] = append(received[change.ID], change.Record["code"])
	}

	assert.Equal(t, map[string][]any{"middle": {"10", "100"}, "named": {"100", "101"}}, received)
}

// BenchmarkDispatch measures one insert sent to 100 subscribers of one user, whose filters are
// the same (one query) or all different (one query each).
func BenchmarkDispatch(b *testing.B) {
	list := make([]string, 100)
	for index := range list {
		list[index] = fmt.Sprint(index + 1)
	}
	tests := []struct {
		name   string
		filter func(index int) []string
	}{
		{name: "none", filter: func(int) []string { return nil }},
		{name: "same", filter: func(int) []string { return []string{"score=gt.0"} }},
		{name: "distinct-eq", filter: func(index int) []string { return []string{fmt.Sprintf("score=eq.%d", index)} }},
		{name: "distinct-gt", filter: func(index int) []string { return []string{fmt.Sprintf("score=gt.%d", index)} }},
		{name: "distinct-ten-lists-of-100", filter: func(index int) []string {
			filters := []string{fmt.Sprintf("score=gt.%d", index)}
			for len(filters) < 10 {
				filters = append(filters, "id=in.("+strings.Join(list, ",")+")")
			}
			return filters
		}},
	}
	for _, test := range tests {
		b.Run(test.name, func(b *testing.B) {
			_, _, catalog := setUp(b)
			hub := changes.NewHub(catalog, slog.New(slog.NewTextHandler(io.Discard, nil)))
			subscriptions := make([]string, 100)
			for index := range subscriptions {
				subscriptions[index] = subscription(fmt.Sprint(index), test.filter(index)...)
			}
			session := newClient(b, hub, catalog, alice, subscriptions...)
			for b.Loop() {
				hub.Dispatch(context.Background(), insertedNote("1", aliceID))
				for len(session.Outbox()) > 0 {
					<-session.Outbox()
				}
			}
		})
	}
}
