//go:build integration

package postgres_test

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/postgres"
)

const (
	testProjectOwner     = "realtime_tests_project_owner"
	testPlatformRole     = "realtime_tests_platform"
	testPlatformPassword = "realtime-tests-platform-password"
)

// platformPool connects as a login role laid out as baseveo-infra's baseveo_platform, while
// testProjectOwner owns the database and is a member of the request roles, as baseveo_api is.
// The superuser pool restores the database owner and removes what the role created afterwards.
func platformPool(t *testing.T) (superuser *pgxpool.Pool, platform *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("BASEVEO_REALTIME_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("BASEVEO_REALTIME_TEST_DATABASE_URL is not set")
	}
	superuser, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(superuser.Close)

	var database, previousOwner string
	require.NoError(t, superuser.QueryRow(t.Context(),
		"SELECT current_database(), datdba::regrole::text FROM pg_database WHERE datname = current_database()",
	).Scan(&database, &previousOwner))
	const reset = `
		DROP SCHEMA IF EXISTS realtime_tests CASCADE;
		DROP SCHEMA IF EXISTS realtime CASCADE;
		DROP SCHEMA IF EXISTS baseveo CASCADE;
		DROP PUBLICATION IF EXISTS baseveo_realtime;`
	_, err = superuser.Exec(t.Context(), reset+`
		DO $$
		BEGIN
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'anon') THEN
				CREATE ROLE anon NOLOGIN;
			END IF;
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'authenticated') THEN
				CREATE ROLE authenticated NOLOGIN;
			END IF;
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'service_role') THEN
				CREATE ROLE service_role NOLOGIN BYPASSRLS;
			END IF;
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '`+testProjectOwner+`') THEN
				CREATE ROLE `+testProjectOwner+` NOLOGIN;
			END IF;
			IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '`+testPlatformRole+`') THEN
				CREATE ROLE `+testPlatformRole+` LOGIN PASSWORD '`+testPlatformPassword+`';
			END IF;
		END
		$$;
		GRANT anon, authenticated, service_role TO `+testPlatformRole+` WITH ADMIN OPTION;
		GRANT anon, authenticated, service_role TO `+testProjectOwner+`;
		GRANT `+testProjectOwner+` TO `+testPlatformRole+`;
		GRANT CREATE ON DATABASE "`+database+`" TO `+testPlatformRole+`;
		ALTER DATABASE "`+database+`" OWNER TO `+testProjectOwner)
	require.NoError(t, err)
	t.Cleanup(func() {
		// t.Context is already canceled when cleanups run.
		_, cleanupErr := superuser.Exec(context.Background(), reset+`
			ALTER DATABASE "`+database+`" OWNER TO `+previousOwner)
		assert.NoError(t, cleanupErr)
	})

	settings := superuser.Config().Copy()
	settings.ConnConfig.User = testPlatformRole
	settings.ConnConfig.Password = testPlatformPassword
	platform, err = pgxpool.NewWithConfig(t.Context(), settings)
	require.NoError(t, err)
	t.Cleanup(platform.Close)
	return superuser, platform
}

func TestProjectsOwnTheMessagesTableAndThePublicationWhenThePlatformMigrates(t *testing.T) {
	superuser, platform := platformPool(t)

	err := postgres.Migrate(t.Context(), platform)

	require.NoError(t, err)
	var messagesOwner, publicationOwner, schemaOwner string
	var projectCanCreate bool
	require.NoError(t, superuser.QueryRow(t.Context(), `
		SELECT (SELECT relowner::regrole::text FROM pg_class WHERE oid = 'realtime.messages'::regclass),
		       (SELECT pubowner::regrole::text FROM pg_publication WHERE pubname = 'baseveo_realtime'),
		       (SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = 'realtime'),
		       has_schema_privilege($1, 'realtime', 'CREATE')`, testProjectOwner,
	).Scan(&messagesOwner, &publicationOwner, &schemaOwner, &projectCanCreate))
	assert.Equal(t, testProjectOwner, messagesOwner)
	assert.Equal(t, testProjectOwner, publicationOwner)
	assert.Equal(t, testPlatformRole, schemaOwner)
	assert.False(t, projectCanCreate)
}

func TestTheProjectOwnerWritesChannelPoliciesAndPublishesItsTables(t *testing.T) {
	superuser, platform := platformPool(t)
	require.NoError(t, postgres.Migrate(t.Context(), platform))

	_, err := superuser.Exec(t.Context(), `
		CREATE SCHEMA realtime_tests AUTHORIZATION `+testProjectOwner+`;
		SET ROLE `+testProjectOwner+`;
		CREATE POLICY rooms ON realtime.messages FOR SELECT TO authenticated USING (topic = 'room');
		CREATE TABLE realtime_tests.notes (id bigint PRIMARY KEY);
		ALTER PUBLICATION baseveo_realtime ADD TABLE realtime_tests.notes;
		RESET ROLE`)

	assert.NoError(t, err)
}

func TestMigrateTwiceKeepsTheProjectOwnerOfMessages(t *testing.T) {
	superuser, platform := platformPool(t)
	require.NoError(t, postgres.Migrate(t.Context(), platform))

	err := postgres.Migrate(t.Context(), platform)

	require.NoError(t, err)
	var messagesOwner string
	require.NoError(t, superuser.QueryRow(t.Context(),
		"SELECT relowner::regrole::text FROM pg_class WHERE oid = 'realtime.messages'::regclass").Scan(&messagesOwner))
	assert.Equal(t, testProjectOwner, messagesOwner)
}
