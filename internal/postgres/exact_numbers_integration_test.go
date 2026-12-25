//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/channels"
	"github.com/baseveo/baseveo-realtime/internal/postgres"
)

// exactNumbersFixture has every kind of exact number in a published table, a table keyed by a
// numeric, and a table keyed by a bigint for the extremes and the keys above 2^53.
const exactNumbersFixture = `
	CREATE DOMAIN realtime_tests.money_amount AS numeric(14,2);
	CREATE DOMAIN realtime_tests.amount_list AS numeric[];
	CREATE TABLE realtime_tests.payments (
		id bigint PRIMARY KEY,
		amount numeric(14,2),
		splits numeric[],
		price realtime_tests.money_amount,
		totals realtime_tests.amount_list,
		ratio double precision,
		quantity integer,
		data jsonb
	);
	CREATE TABLE realtime_tests.rates (code numeric PRIMARY KEY, label text);
	GRANT SELECT ON realtime_tests.payments, realtime_tests.rates TO service_role;
	ALTER PUBLICATION baseveo_realtime ADD TABLE realtime_tests.payments, realtime_tests.rates`

// message is what a client receives for a change.
type message struct {
	Type      string         `json:"type"`
	Code      string         `json:"code"`
	ID        string         `json:"id"`
	Event     string         `json:"event"`
	Record    map[string]any `json:"record"`
	OldRecord map[string]any `json:"old_record"`
}

// subscribedClient streams the schema's changes to a session of the service role, subscribed
// with each of subscriptions. It returns the superuser pool, to make changes, and a function
// that waits for the next count messages the client receives.
func subscribedClient(t *testing.T, subscriptions ...string) (*pgxpool.Pool, func(count int) []message) {
	t.Helper()
	url, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), exactNumbersFixture)
	require.NoError(t, err)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := changes.NewHub(catalog, logger)
	references := 0
	session := changes.NewSession(changes.SessionOptions{
		Baseline:             callerrole.Caller{Role: callerrole.Service},
		Catalog:              catalog,
		Now:                  time.Now,
		MaxSubscriptions:     len(subscriptions),
		OutboxSize:           64,
		Channels:             channels.NewRegistry(func() string { references++; return "ref-" + strconv.Itoa(references) }),
		MaxMessagesPerSecond: 1000,
	})
	hub.Add(session)
	for _, subscription := range subscriptions {
		session.Handle(t.Context(), []byte(subscription))
		var reply message
		require.NoError(t, json.Unmarshal((<-session.Outbox()).Data, &reply))
		require.Equal(t, "subscribed", reply.Type, subscription)
	}

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		postgres.NewStream(url, schema, logger).Run(ctx, hub)
		close(stopped)
	}()
	t.Cleanup(func() { cancel(); <-stopped })
	// The session subscribed before the stream started, so it is told to read its data again.
	var started message
	require.NoError(t, json.Unmarshal((<-session.Outbox()).Data, &started))
	require.Equal(t, "changes_missed", started.Code)

	return pool, func(count int) []message {
		t.Helper()
		received := make([]message, 0, count)
		for len(received) < count {
			select {
			case raw := <-session.Outbox():
				var decoded message
				require.NoError(t, json.Unmarshal(raw.Data, &decoded))
				received = append(received, decoded)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "missing messages", "received %d of %d: %v", len(received), count, received)
			}
		}
		return received
	}
}

func TestChangesSendExactNumbersAsStrings(t *testing.T) {
	pool, receive := subscribedClient(t,
		`{"type":"subscribe","id":"payments","table":"payments"}`,
		`{"type":"subscribe","id":"rates","table":"rates"}`,
	)
	// Each change is made once the previous one is received: the row is read again when it is
	// sent, and a later change would already have replaced it.
	tests := []struct {
		name              string
		statement         string
		expectedID        string
		expectedEvent     string
		expectedRecord    map[string]any
		expectedOldRecord map[string]any
	}{
		{
			name:       "insert, through domains and arrays, nulls kept, float and JSON documents left alone",
			statement:  `INSERT INTO realtime_tests.payments VALUES (-9223372036854775808, 19.99, '{1.50,NULL}', 19.90, '{2.00,NULL}', 0.5, 3, '{"cost": 12.5}')`,
			expectedID: "payments", expectedEvent: "INSERT",
			expectedRecord: map[string]any{
				"id": "-9223372036854775808", "amount": "19.99", "splits": []any{"1.50", nil}, "price": "19.90", "totals": []any{"2.00", nil},
				"ratio": 0.5, "quantity": float64(3), "data": map[string]any{"cost": 12.5},
			},
		},
		{
			name:       "trailing zeros kept, nulls stay null",
			statement:  `INSERT INTO realtime_tests.payments VALUES (9223372036854775807, 20.00, NULL, NULL, NULL, NULL, NULL, NULL)`,
			expectedID: "payments", expectedEvent: "INSERT",
			expectedRecord: map[string]any{
				"id": "9223372036854775807", "amount": "20.00", "splits": nil, "price": nil, "totals": nil, "ratio": nil, "quantity": nil, "data": nil,
			},
		},
		{
			name:       "update, record and old key",
			statement:  `UPDATE realtime_tests.payments SET id = 9007199254740993, amount = 0.10 WHERE id = 9223372036854775807`,
			expectedID: "payments", expectedEvent: "UPDATE",
			expectedRecord: map[string]any{
				"id": "9007199254740993", "amount": "0.10", "splits": nil, "price": nil, "totals": nil, "ratio": nil, "quantity": nil, "data": nil,
			},
			expectedOldRecord: map[string]any{"id": "9223372036854775807"},
		},
		{name: "delete by a bigint key above 2^53",
			statement:  `DELETE FROM realtime_tests.payments WHERE id = 9007199254740993`,
			expectedID: "payments", expectedEvent: "DELETE", expectedOldRecord: map[string]any{"id": "9007199254740993"}},
		{name: "insert keyed by a numeric",
			statement:  `INSERT INTO realtime_tests.rates VALUES (9007199254740994.10, 'rate')`,
			expectedID: "rates", expectedEvent: "INSERT", expectedRecord: map[string]any{"code": "9007199254740994.10", "label": "rate"}},
		{name: "delete by a numeric key",
			statement:  `DELETE FROM realtime_tests.rates WHERE code = 9007199254740994.10`,
			expectedID: "rates", expectedEvent: "DELETE", expectedOldRecord: map[string]any{"code": "9007199254740994.10"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := pool.Exec(t.Context(), test.statement)
			require.NoError(t, err)

			change := receive(1)[0]

			assert.Equal(t, test.expectedID, change.ID)
			assert.Equal(t, test.expectedEvent, change.Event)
			assert.Equal(t, test.expectedRecord, change.Record)
			assert.Equal(t, test.expectedOldRecord, change.OldRecord)
		})
	}
}

func TestAFilterOnANumericColumnComparesNumbers(t *testing.T) {
	pool, receive := subscribedClient(t, `{"type":"subscribe","id":"large","table":"rates","filter":"code=eq.150"}`)
	_, err := pool.Exec(t.Context(), `INSERT INTO realtime_tests.rates VALUES (50.00, 'small'), (150.00, 'large')`)
	require.NoError(t, err)

	received := receive(1)

	assert.Equal(t, map[string]any{"code": "150.00", "label": "large"}, received[0].Record)
}

func TestDescribeReadsTheExactTypesThroughDomainsAndArrays(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), exactNumbersFixture)
	require.NoError(t, err)

	info, err := catalog.Describe(t.Context(), "payments")

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"id": "bigint", "amount": "numeric", "splits": "numeric[]", "price": "numeric", "totals": "numeric[]"}, info.ExactTypes)
}
