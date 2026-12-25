//go:build integration

package postgres_test

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/postgres"
)

// reader is a client that reads its data again when told that it missed changes, then follows
// the stream. It keeps, for each user, the notes they know of.
type reader struct {
	t       *testing.T
	pool    *pgxpool.Pool
	catalog *postgres.Catalog
	// duringRead runs once the data is read again, before the stream goes on.
	duringRead func()

	mutex  sync.Mutex
	missed int
	known  map[string]map[int]bool
}

func (reader *reader) Dispatch(ctx context.Context, change changes.Change) {
	id, err := strconv.Atoi(change.New["id"])
	if reader.succeeds(ctx, err) {
		reader.learn(ctx, id)
	}
}

func (reader *reader) Missed(ctx context.Context) {
	rows, err := reader.pool.Query(ctx, "SELECT id FROM realtime_tests.notes")
	if !reader.succeeds(ctx, err) {
		return
	}
	var ids []int
	for rows.Next() {
		var id int
		reader.succeeds(ctx, rows.Scan(&id))
		ids = append(ids, id)
	}
	reader.succeeds(ctx, rows.Err())
	for _, id := range ids {
		reader.learn(ctx, id)
	}
	reader.mutex.Lock()
	reader.missed++
	duringRead := reader.duringRead
	reader.mutex.Unlock()
	duringRead()
}

// learn records the note for each user allowed to read it.
func (reader *reader) learn(ctx context.Context, id int) {
	table, err := reader.catalog.Describe(ctx, "notes")
	if !reader.succeeds(ctx, err) {
		return
	}
	for _, caller := range []callerrole.Caller{alice, bob} {
		_, visible, err := reader.catalog.Row(ctx, caller, table, []changes.Column{{Name: "id", Value: strconv.Itoa(id)}}, nil)
		reader.succeeds(ctx, err)
		if visible {
			reader.mutex.Lock()
			reader.known[caller.UserID][id] = true
			reader.mutex.Unlock()
		}
	}
}

// succeeds reports a failure without stopping the test: it runs outside the test's goroutine. The
// end of the test interrupts a read under way, which is not a failure.
func (reader *reader) succeeds(ctx context.Context, err error) bool {
	if err != nil && ctx.Err() == nil {
		reader.t.Errorf("read the notes: %v", err)
	}
	return err == nil
}

func (reader *reader) timesMissed() int {
	reader.mutex.Lock()
	defer reader.mutex.Unlock()
	return reader.missed
}

func (reader *reader) knows(userID string, id int) bool {
	reader.mutex.Lock()
	defer reader.mutex.Unlock()
	return reader.known[userID][id]
}

// TestAWriteBeforeTheNewSlotIsReadAgain holds the stream back while it creates its slot, on the
// first connection and after an interruption, and writes in the meantime.
func TestAWriteBeforeTheNewSlotIsReadAgain(t *testing.T) {
	tests := []struct {
		name        string
		interrupted bool
	}{
		{name: "first connection"},
		{name: "after an interruption", interrupted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			url, pool, catalog := setUp(t)
			write := func(id int, owner string) {
				_, err := pool.Exec(t.Context(), "INSERT INTO realtime_tests.notes (id, owner, title) VALUES ($1, $2, 'new')", id, owner)
				assert.NoError(t, err)
			}
			client := &reader{t: t, pool: pool, catalog: catalog, known: map[string]map[int]bool{aliceID: {}, bobID: {}}, duringRead: func() {}}
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan struct{})
			start := func() {
				go func() {
					defer close(stopped)
					postgres.NewStream(url, schema, slog.New(slog.DiscardHandler)).Run(ctx, client)
				}()
			}
			t.Cleanup(func() { cancel(); <-stopped })
			alreadyMissed := 0
			if test.interrupted {
				start()
				waitForSlot(t, pool)
				require.Eventually(t, func() bool { return client.timesMissed() == 1 }, 5*time.Second, 10*time.Millisecond)
				alreadyMissed = 1
			}
			// Postgres only finishes creating a slot once the transactions already writing end.
			blocker, err := pool.Begin(t.Context())
			require.NoError(t, err)
			_, err = blocker.Exec(t.Context(), "SELECT pg_current_xact_id()")
			require.NoError(t, err)
			client.mutex.Lock()
			client.duringRead = func() { write(12, aliceID) }
			client.mutex.Unlock()
			if test.interrupted {
				_, err = pool.Exec(t.Context(), "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'baseveo_realtime_%'")
				require.NoError(t, err)
			} else {
				start()
			}
			waiting := assert.Eventually(t, func() bool { return slotIsBeingCreated(t, pool) }, 10*time.Second, 10*time.Millisecond)

			write(10, aliceID)
			write(11, bobID)
			missedTooEarly := client.timesMissed() != alreadyMissed
			require.NoError(t, blocker.Rollback(t.Context()))

			require.True(t, waiting, "the stream never waited for its slot")
			assert.False(t, missedTooEarly, "clients were told to read again before the stream resumed")
			assert.Eventually(t, func() bool { return client.knows(aliceID, 10) && client.knows(bobID, 11) }, 5*time.Second, 10*time.Millisecond, "a write made before the slot is lost")
			assert.Eventually(t, func() bool { return client.knows(aliceID, 12) }, 5*time.Second, 10*time.Millisecond, "a write made during the new read is lost")
			assert.False(t, client.knows(bobID, 10) || client.knows(bobID, 12), "bob learns of a note of alice")
			assert.False(t, client.knows(aliceID, 11), "alice learns of a note of bob")
			assert.Equal(t, alreadyMissed+1, client.timesMissed())
		})
	}
}

func slotIsBeingCreated(t *testing.T, pool *pgxpool.Pool) bool {
	t.Helper()
	var waiting bool
	err := pool.QueryRow(t.Context(), `
		SELECT EXISTS (SELECT FROM pg_stat_activity
		               WHERE backend_type = 'walsender' AND query LIKE 'CREATE_REPLICATION_SLOT%'
		                 AND datname = current_database() AND wait_event_type = 'Lock')`,
	).Scan(&waiting)
	return err == nil && waiting
}
