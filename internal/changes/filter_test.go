package changes

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseFilterReadsEveryOperator(t *testing.T) {
	tests := []struct {
		condition string
		want      Filter
	}{
		{condition: "id=eq.1", want: Filter{Column: "id", Operator: Equal, Values: []string{"1"}}},
		{condition: "id=neq.1", want: Filter{Column: "id", Operator: NotEqual, Values: []string{"1"}}},
		{condition: "id=lt.1", want: Filter{Column: "id", Operator: LessThan, Values: []string{"1"}}},
		{condition: "id=lte.1", want: Filter{Column: "id", Operator: LessOrEqual, Values: []string{"1"}}},
		{condition: "id=gt.1.5", want: Filter{Column: "id", Operator: GreaterThan, Values: []string{"1.5"}}},
		{condition: "id=gte.1", want: Filter{Column: "id", Operator: GreaterOrEqual, Values: []string{"1"}}},
		{condition: "id=in.(1,2)", want: Filter{Column: "id", Operator: In, Values: []string{"1", "2"}}},
		{condition: "title=eq.", want: Filter{Column: "title", Operator: Equal, Values: []string{""}}},
		{condition: "title=eq.a=b&c,(d)", want: Filter{Column: "title", Operator: Equal, Values: []string{"a=b&c,(d)"}}},
		{condition: `title=in.("a,b","say \"hi\"","c:\\d",,)`, want: Filter{Column: "title", Operator: In, Values: []string{"a,b", `say "hi"`, `c:\d`, "", ""}}},
		{condition: `title=in.("")`, want: Filter{Column: "title", Operator: In, Values: []string{""}}},
	}
	for _, test := range tests {
		t.Run(test.condition, func(t *testing.T) {
			filter, err := parseFilter(test.condition)

			require.NoError(t, err)
			assert.Equal(t, test.want, filter)
		})
	}
}

// numbers returns "1,2,…,count".
func numbers(count int) string {
	values := make([]string, count)
	for index := range values {
		values[index] = strconv.Itoa(index + 1)
	}
	return strings.Join(values, ",")
}

func conditions(count int) []string {
	list := make([]string, count)
	for index := range list {
		list[index] = "id=neq." + strconv.Itoa(index)
	}
	return list
}

func TestSubscribeChecksTheFilters(t *testing.T) {
	tests := []struct {
		name        string
		filter      any
		filterError error
		wantReason  any
	}{
		{name: "no condition", filter: []string{}},
		{name: "ten conditions", filter: conditions(10)},
		{name: "eleven conditions", filter: conditions(11), wantReason: "too_many_conditions"},
		{name: "a hundred values", filter: "id=in.(" + numbers(100) + ")"},
		{name: "a hundred and one values", filter: "id=in.(" + numbers(101) + ")", wantReason: "too_many_values"},
		{name: "list without parentheses", filter: "id=in.1,2", wantReason: "malformed_list"},
		{name: "list with one parenthesis", filter: "id=in.(", wantReason: "malformed_list"},
		{name: "empty list", filter: "id=in.()", wantReason: "malformed_list"},
		{name: "unclosed quote", filter: `id=in.("1)`, wantReason: "malformed_list"},
		{name: "unknown escape", filter: `id=in.("\n")`, wantReason: "malformed_list"},
		{name: "backslash at the end", filter: `id=in.("\)`, wantReason: "malformed_list"},
		{name: "empty condition in a list", filter: []string{"id=eq.1", ""}, wantReason: "invalid_filter_syntax"},
		{name: "second condition on an unknown column", filter: []string{"id=eq.1", "secret=eq.1"}, wantReason: "unknown_column"},
		{name: "value the type refuses", filter: "id=eq.abc", filterError: ErrFilterValue, wantReason: "invalid_filter_value"},
		{name: "type without the operator", filter: "id=gt.1", filterError: ErrFilterType, wantReason: "unsupported_column_type"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.filterError = test.filterError
			session := newTestSession(sessionSetup{catalog: catalog})
			message, err := json.Marshal(map[string]any{"type": "subscribe", "id": "a", "table": "notes", "filter": test.filter})
			require.NoError(t, err)

			session.Handle(context.Background(), message)

			reply := drain(session)[0]
			assert.Equal(t, test.wantReason, reply["reason"])
			if test.wantReason == nil {
				assert.Equal(t, "subscribed", reply["type"])
			} else {
				assert.Equal(t, "invalid_filter", reply["code"])
			}
		})
	}
}

func TestAFailedFilterCheckIsNotBlamedOnTheClient(t *testing.T) {
	catalog := newCatalog()
	catalog.filterError = errFakeDatabase
	session := newTestSession(sessionSetup{catalog: catalog})

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes","filter":"id=eq.1"}`))

	assert.Equal(t, "internal_error", drain(session)[0]["code"])
}

func TestADeleteSubscriptionIsRefusedForOneFilterOutsideTheKey(t *testing.T) {
	session := newTestSession(sessionSetup{})

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes","event":"DELETE","filter":["id=gt.1","owner=gt.0"]}`))

	assert.Equal(t, "delete_filter_outside_key", drain(session)[0]["reason"])
}
