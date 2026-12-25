//go:build integration

package postgres_test

import (
	"context"
	"io"
	"log/slog"
	"os"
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

const (
	schema  = "realtime_tests"
	aliceID = "00000000-0000-4000-8000-00000000000a"
	bobID   = "00000000-0000-4000-8000-00000000000b"
)

var (
	alice = callerrole.Caller{Role: callerrole.Authenticated, UserID: aliceID}
	bob   = callerrole.Caller{Role: callerrole.Authenticated, UserID: bobID}
	key1  = []changes.Column{{Name: "id", Value: "1"}}
)

// setUp migrates the disposable database named by BASEVEO_REALTIME_TEST_DATABASE_URL, which
// needs wal_level=logical, with a published notes table where each user sees their own notes
// and an unpublished drafts table.
func setUp(t testing.TB) (string, *pgxpool.Pool, *postgres.Catalog) {
	t.Helper()
	url := os.Getenv("BASEVEO_REALTIME_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("BASEVEO_REALTIME_TEST_DATABASE_URL is not set")
	}
	pool, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(t.Context(), `
		DROP SCHEMA IF EXISTS realtime_tests CASCADE;
		DROP SCHEMA IF EXISTS realtime CASCADE;
		DROP PUBLICATION IF EXISTS baseveo_realtime`)
	require.NoError(t, err)
	require.NoError(t, postgres.Migrate(t.Context(), pool))
	_, err = pool.Exec(t.Context(), `
		CREATE SCHEMA realtime_tests;
		GRANT USAGE ON SCHEMA realtime_tests TO anon, authenticated, service_role;
		CREATE TABLE realtime_tests.notes (
			title text,
			id bigint PRIMARY KEY,
			owner uuid NOT NULL,
			score numeric
		);
		ALTER TABLE realtime_tests.notes ENABLE ROW LEVEL SECURITY;
		GRANT SELECT ON realtime_tests.notes TO authenticated;
		CREATE POLICY own_notes ON realtime_tests.notes FOR SELECT TO authenticated
			USING (owner = baseveo.user_id());
		CREATE TABLE realtime_tests.drafts (id bigint PRIMARY KEY);
		ALTER PUBLICATION baseveo_realtime ADD TABLE realtime_tests.notes`)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "INSERT INTO realtime_tests.notes (id, owner, title, score) VALUES (1, $1, 'hello', 1.5)", aliceID)
	require.NoError(t, err)
	return url, pool, postgres.NewCatalog(loginPool(t, pool), pool, schema, 5*time.Second)
}

const (
	testLoginRole     = "realtime_tests_login"
	testLoginPassword = "realtime-tests-login-password"
)

// loginPool connects as a login role that can reach nothing but the three request roles, as
// the service's request pool does in production, after creating it with the superuser pool.
func loginPool(t testing.TB, superuserPool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	_, err := superuserPool.Exec(t.Context(), `
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '`+testLoginRole+`') THEN
				CREATE ROLE `+testLoginRole+` LOGIN NOINHERIT PASSWORD '`+testLoginPassword+`';
			END IF;
		END
		$$;
		GRANT anon, authenticated, service_role TO `+testLoginRole)
	require.NoError(t, err)

	settings := superuserPool.Config().Copy()
	settings.ConnConfig.User = testLoginRole
	settings.ConnConfig.Password = testLoginPassword
	pool, err := pgxpool.NewWithConfig(t.Context(), settings)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, callerrole.CheckLoginRole(t.Context(), pool))
	return pool
}

func TestDescribeReadsColumnsKeyAndPublication(t *testing.T) {
	_, _, catalog := setUp(t)

	info, err := catalog.Describe(t.Context(), "notes")

	require.NoError(t, err)
	assert.Equal(t, changes.TableInfo{
		Name:       "notes",
		Columns:    map[string]string{"title": "text", "id": "bigint", "owner": "uuid", "score": "numeric"},
		Collations: map[string]string{},
		ExactTypes: map[string]string{"id": "bigint", "score": "numeric"},
		Key:        []string{"id"},
		Published:  true,
	}, info)
}

func TestDescribeReportsAnUnpublishedTable(t *testing.T) {
	_, _, catalog := setUp(t)

	info, err := catalog.Describe(t.Context(), "drafts")

	require.NoError(t, err)
	assert.False(t, info.Published)
}

func TestDescribeReportsAMissingTable(t *testing.T) {
	_, _, catalog := setUp(t)

	_, err := catalog.Describe(t.Context(), "ghosts")

	assert.ErrorIs(t, err, changes.ErrTableNotFound)
}

func TestMayReadFollowsTheGrants(t *testing.T) {
	tests := []struct {
		name string
		role string
		want bool
	}{
		{name: "granted", role: callerrole.Authenticated, want: true},
		{name: "not granted", role: callerrole.Anonymous, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, catalog := setUp(t)

			allowed, err := catalog.MayRead(t.Context(), test.role, "notes")

			require.NoError(t, err)
			assert.Equal(t, test.want, allowed)
		})
	}
}

func TestSeesAllRowsFollowsRowLevelSecurity(t *testing.T) {
	tests := []struct {
		name  string
		role  string
		table string
		want  bool
	}{
		{name: "table under row level security", role: callerrole.Authenticated, table: "notes", want: false},
		{name: "role bypassing row level security", role: callerrole.Service, table: "notes", want: true},
		{name: "table without row level security", role: callerrole.Anonymous, table: "drafts", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, catalog := setUp(t)

			seesAll, err := catalog.SeesAllRows(t.Context(), test.role, test.table)

			require.NoError(t, err)
			assert.Equal(t, test.want, seesAll)
		})
	}
}

func equal(column, value string) changes.Filter {
	return changes.Filter{Column: column, Operator: changes.Equal, Values: []string{value}}
}

func TestRowFollowsRowLevelSecurityAndTheFilter(t *testing.T) {
	tests := []struct {
		name        string
		caller      callerrole.Caller
		filters     []changes.Filter
		wantVisible bool
	}{
		{name: "owner", caller: alice, wantVisible: true},
		{name: "other user", caller: bob, wantVisible: false},
		{name: "role without select", caller: callerrole.Caller{Role: callerrole.Anonymous}, wantVisible: false},
		{name: "matching filter", caller: alice, filters: []changes.Filter{equal("title", "hello")}, wantVisible: true},
		{name: "other filter value", caller: alice, filters: []changes.Filter{equal("title", "bye")}, wantVisible: false},
		{name: "filter value the type rejects", caller: alice, filters: []changes.Filter{equal("owner", "not-a-uuid")}, wantVisible: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, catalog := setUp(t)
			table, err := catalog.Describe(t.Context(), "notes")
			require.NoError(t, err)

			_, visible, err := catalog.Row(t.Context(), test.caller, table, key1, test.filters)

			require.NoError(t, err)
			assert.Equal(t, test.wantVisible, visible)
		})
	}
}

func TestRowPoliciesReadTheCallersAppMetadata(t *testing.T) {
	tests := []struct {
		name        string
		metadata    string
		wantVisible bool
	}{
		{name: "moderator", metadata: `{"moderator":true}`, wantVisible: true},
		{name: "other user", metadata: `{"plan":"pro"}`, wantVisible: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, pool, catalog := setUp(t)
			_, err := pool.Exec(t.Context(), `
				CREATE POLICY moderators ON realtime_tests.notes FOR SELECT TO authenticated
					USING ((baseveo.app_metadata()->>'moderator')::boolean)`)
			require.NoError(t, err)
			table, err := catalog.Describe(t.Context(), "notes")
			require.NoError(t, err)
			caller := callerrole.Caller{Role: callerrole.Authenticated, UserID: bob.UserID, AppMetadata: test.metadata}

			_, visible, err := catalog.Row(t.Context(), caller, table, key1, nil)

			require.NoError(t, err)
			assert.Equal(t, test.wantVisible, visible)
		})
	}
}

func TestRowReturnsTheRecordAsJSON(t *testing.T) {
	_, _, catalog := setUp(t)
	table, err := catalog.Describe(t.Context(), "notes")
	require.NoError(t, err)

	record, _, err := catalog.Row(t.Context(), alice, table, key1, nil)

	require.NoError(t, err)
	assert.JSONEq(t, `{"id":"1","owner":"`+aliceID+`","title":"hello","score":"1.5"}`, string(record))
}

func TestKeyRecordTypesTheValues(t *testing.T) {
	_, _, catalog := setUp(t)
	table, err := catalog.Describe(t.Context(), "notes")
	require.NoError(t, err)

	record, err := catalog.KeyRecord(t.Context(), table, key1)

	require.NoError(t, err)
	assert.JSONEq(t, `{"id":"1"}`, string(record))
}

func TestMatchesComparesAsTheColumnType(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "same number written differently", value: "1.50", want: true},
		{name: "other number", value: "2", want: false},
		{name: "not a number", value: "abc", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, catalog := setUp(t)
			table, err := catalog.Describe(t.Context(), "notes")
			require.NoError(t, err)

			matches, err := catalog.Matches(t.Context(), table, []changes.Filter{equal("score", "1.5")}, map[string]string{"score": test.value})

			require.NoError(t, err)
			assert.Equal(t, test.want, matches)
		})
	}
}

// recorder keeps what the stream delivers.
type recorder struct {
	mutex    sync.Mutex
	received []changes.Change
}

func (recorder *recorder) Dispatch(_ context.Context, change changes.Change) {
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	change.CommitTime = time.Time{}
	recorder.received = append(recorder.received, change)
}

func (recorder *recorder) Missed(context.Context) {}

func (recorder *recorder) changes() []changes.Change {
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	return append([]changes.Change(nil), recorder.received...)
}

func TestTheStreamDeliversCommittedChangesOfTheSchema(t *testing.T) {
	url, pool, _ := setUp(t)
	received := &recorder{}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		postgres.NewStream(url, schema, slog.New(slog.NewTextHandler(io.Discard, nil))).Run(ctx, received)
		close(stopped)
	}()
	t.Cleanup(func() { cancel(); <-stopped })
	waitForSlot(t, pool)

	transaction, err := pool.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), "INSERT INTO realtime_tests.notes (id, owner, title) VALUES (5, $1, 'rolled back')", bobID)
	require.NoError(t, err)
	require.NoError(t, transaction.Rollback(t.Context()))
	_, err = pool.Exec(t.Context(), "INSERT INTO realtime_tests.notes (id, owner, title) VALUES (2, $1, 'new')", bobID)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "UPDATE realtime_tests.notes SET id = 3 WHERE id = 2")
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "DELETE FROM realtime_tests.notes WHERE id = 3")
	require.NoError(t, err)

	want := []changes.Change{
		{Table: "notes", Event: changes.Insert, New: map[string]string{"id": "2", "owner": bobID, "title": "new"}},
		{Table: "notes", Event: changes.Update, New: map[string]string{"id": "3", "owner": bobID, "title": "new"}, Old: map[string]string{"id": "2"}},
		{Table: "notes", Event: changes.Delete, Old: map[string]string{"id": "3"}},
	}
	assert.Eventually(t, func() bool { return len(received.changes()) >= len(want) }, 10*time.Second, 50*time.Millisecond)
	assert.Equal(t, want, received.changes())
}

// waitForSlot waits until the stream's slot is active: changes made before are not streamed.
func waitForSlot(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	require.Eventually(t, func() bool {
		var active bool
		err := pool.QueryRow(t.Context(),
			"SELECT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name LIKE 'baseveo_realtime_%' AND active)",
		).Scan(&active)
		return err == nil && active
	}, 10*time.Second, 50*time.Millisecond)
}

func TestAPolicyThatResetsTheRoleCannotReadWhatOnlyTheOwnerMay(t *testing.T) {
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), `
		CREATE FUNCTION realtime_tests.drafts_after_reset() RETURNS bigint LANGUAGE plpgsql AS $$
			BEGIN
				RESET ROLE;
				RETURN (SELECT count(*) FROM realtime_tests.drafts);
			END $$;
		GRANT EXECUTE ON FUNCTION realtime_tests.drafts_after_reset() TO authenticated;
		CREATE POLICY reset_role ON realtime_tests.notes AS RESTRICTIVE FOR SELECT TO authenticated
			USING (realtime_tests.drafts_after_reset() >= 0)`)
	require.NoError(t, err)
	table, err := catalog.Describe(t.Context(), "notes")
	require.NoError(t, err)

	_, visible, err := catalog.Row(t.Context(), alice, table, key1, nil)

	require.NoError(t, err)
	assert.False(t, visible, "the policy's read of drafts is refused, so the row stays hidden")
}
