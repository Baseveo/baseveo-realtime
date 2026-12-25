package changes

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
)

func TestRefusalsSayWhichPartOfTheMessageIsWrong(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected map[string]any
	}{
		{
			name: "broken JSON", message: `{"type": subscribe}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_json", "position": float64(10),
				"message": "messages must be JSON objects with a type",
			},
		},
		{
			name: "unknown type", message: `{"type":"subscribed"}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "unknown_type", "parameter": "type",
				"message": `unknown message type "subscribed"`, "expected": []any{"subscribe", "unsubscribe", "join", "leave", "broadcast", "track", "untrack", "auth", "ping"},
			},
		},
		{
			name: "unknown field", message: `{"type":"subscribe","id":"a","table":"notes","filters":"id=eq.1"}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "unknown_field", "parameter": "filters",
				"message": `unknown field "filters"`,
				"expected": []any{
					"type", "id", "table", "event", "filter", "access_token", "ref", "topic", "private", "self", "presence_key", "payload",
				},
			},
		},
		{
			name: "field of the wrong type", message: `{"type":"subscribe","id":7,"table":"notes"}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_field_type", "parameter": "id",
				"message": `field "id" must be a string`,
			},
		},
		{
			name: "boolean field of the wrong type", message: `{"type":"join","id":"a","topic":"room","private":"yes"}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_field_type", "parameter": "private",
				"message": `field "private" must be a boolean`,
			},
		},
		{
			name: "missing id", message: `{"type":"subscribe","table":"notes"}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_id", "parameter": "id",
				"message": "id must have 1 to 64 characters",
			},
		},
		{
			name: "unknown event", message: `{"type":"subscribe","id":"a","table":"notes","event":"TRUNCATE"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "invalid_message", "reason": "invalid_event", "parameter": "event",
				"message": `unknown event "TRUNCATE"`, "expected": []any{"*", "INSERT", "UPDATE", "DELETE"},
			},
		},
		{
			name: "missing table", message: `{"type":"subscribe","id":"a"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "invalid_message", "reason": "missing_table", "parameter": "table",
				"message": "table is required",
			},
		},
		{
			name: "unknown table", message: `{"type":"subscribe","id":"a","table":"ghosts"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "not_found", "reason": "unknown_table", "parameter": "table",
				"message": `no table "ghosts"`,
			},
		},
		{
			name: "table outside the publication", message: `{"type":"subscribe","id":"a","table":"private"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "table_not_published", "parameter": "table",
				"message": "add the table to the publication: ALTER PUBLICATION baseveo_realtime ADD TABLE private",
			},
		},
		{
			name: "filter without operator", message: `{"type":"subscribe","id":"a","table":"notes","filter":"owner=42"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "invalid_filter", "reason": "invalid_filter_syntax", "parameter": "filter",
				"message": "filter must look like column=eq.value",
			},
		},
		{
			name: "filter with another operator", message: `{"type":"subscribe","id":"a","table":"notes","filter":"owner=like.42"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "invalid_filter", "reason": "unsupported_operator", "parameter": "filter",
				"message": `operator "like" is not supported`, "expected": []any{"eq", "neq", "lt", "lte", "gt", "gte", "in"},
			},
		},
		{
			name: "filter of the wrong type", message: `{"type":"subscribe","id":"a","table":"notes","filter":42}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_field_type", "parameter": "filter",
				"message": `field "filter" must be a string or a list of strings`,
			},
		},
		{
			name: "null in a list of filters", message: `{"type":"subscribe","id":"a","table":"notes","filter":["id=eq.1",null]}`,
			expected: map[string]any{
				"type": "error", "code": "invalid_message", "reason": "invalid_field_type", "parameter": "filter",
				"message": `field "filter" must be a string or a list of strings`,
			},
		},
		{
			name: "filter on an unknown column", message: `{"type":"subscribe","id":"a","table":"notes","filter":"secret=eq.1"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "invalid_filter", "reason": "unknown_column", "parameter": "filter",
				"message": `table "notes" has no column "secret"`, "expected": []any{"id", "owner"},
			},
		},
		{
			name: "role without select", message: `{"type":"subscribe","id":"a","table":"log"}`,
			expected: map[string]any{
				"type": "error", "id": "a", "code": "permission_denied", "reason": "insufficient_privilege", "parameter": "table",
				"message": `the authenticated role has no SELECT on "log"`,
			},
		},
		{
			name: "unknown subscription", message: `{"type":"unsubscribe","id":"z"}`,
			expected: map[string]any{
				"type": "error", "id": "z", "code": "not_found", "reason": "unknown_subscription", "parameter": "id",
				"message": `no subscription with id "z"`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.tables["log"] = TableInfo{Name: "log", Columns: map[string]string{"id": "bigint"}, Key: []string{"id"}, Published: true}
			session := newTestSession(sessionSetup{
				catalog: catalog,
				user:    &SignedIn{UserID: "user-1", ExpiresAt: testStart.Add(time.Hour)},
			})

			session.Handle(context.Background(), []byte(test.message))

			assert.Equal(t, []map[string]any{test.expected}, drain(session))
		})
	}
}

func TestAnUnknownColumnIsNotListedToARoleWithoutSelect(t *testing.T) {
	catalog := newCatalog()
	catalog.readers["notes"] = []string{callerrole.Service}
	session := newTestSession(sessionSetup{catalog: catalog})

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes","filter":"secret=eq.1"}`))

	messages := drain(session)
	require.Len(t, messages, 1)
	assert.Equal(t, "permission_denied", messages[0]["code"])
	assert.NotContains(t, messages[0], "expected")
}

func TestARoleWithoutSelectLearnsNothingAboutTheTable(t *testing.T) {
	tests := []struct {
		name  string
		table string
	}{
		{name: "outside the publication", table: "private"},
		{name: "without a primary key", table: "log"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.readers[test.table] = []string{callerrole.Service}
			session := newTestSession(sessionSetup{catalog: catalog})

			session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"`+test.table+`"}`))

			messages := drain(session)
			require.Len(t, messages, 1)
			assert.Equal(t, "permission_denied", messages[0]["code"])
		})
	}
}

func TestADeleteFilterOutsideTheKeyListsTheKey(t *testing.T) {
	session := newTestSession(sessionSetup{})

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes","event":"DELETE","filter":"owner=eq.42"}`))

	assert.Equal(t, []map[string]any{{
		"type": "error", "id": "a", "code": "invalid_filter", "reason": "delete_filter_outside_key", "parameter": "filter",
		"message":  `"notes" uses row level security: a DELETE subscription may only filter on its primary key`,
		"expected": []any{"id"},
	}}, drain(session))
}

func TestTakenIDsAreNamed(t *testing.T) {
	session := newTestSession(sessionSetup{})
	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))
	drain(session)

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))

	assert.Equal(t, []map[string]any{{
		"type": "error", "id": "a", "code": "duplicate_id", "parameter": "id", "message": `a subscription or channel with id "a" exists`,
	}}, drain(session))
}

func TestAuthSaysWhetherTheTokenExpiredOrIsInvalid(t *testing.T) {
	tests := []struct {
		name           string
		refusal        error
		expectedReason string
	}{
		{name: "expired", refusal: fmt.Errorf("verify: %w", ErrTokenExpired), expectedReason: "token_expired"},
		{name: "forged", refusal: fmt.Errorf("verify: signature"), expectedReason: "invalid_token"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := NewSession(SessionOptions{
				Baseline: anonymous, Catalog: newCatalog(), Tokens: refusingTokens{refusal: test.refusal},
				Now: func() time.Time { return testStart }, MaxSubscriptions: 2, OutboxSize: 4,
				MaxMessagesPerSecond: 10,
			})

			session.Handle(context.Background(), []byte(`{"type":"auth","access_token":"old"}`))

			messages := drain(session)
			require.Len(t, messages, 1)
			assert.Equal(t, "invalid_token", messages[0]["code"])
			assert.Equal(t, test.expectedReason, messages[0]["reason"])
			assert.True(t, strings.HasSuffix(messages[0]["message"].(string), "continuing as anon"), messages[0]["message"])
		})
	}
}

// refusingTokens refuses every token with refusal.
type refusingTokens struct{ refusal error }

func (tokens refusingTokens) Verify(string) (SignedIn, error) {
	return SignedIn{}, tokens.refusal
}
