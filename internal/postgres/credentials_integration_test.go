//go:build integration

package postgres_test

import (
	"context"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/postgres"
)

const (
	openID   = "0199f3c0-8f0a-7c3e-9d5b-3a1f0c2b4d01"
	closedID = "0199f3c0-8f0a-7c3e-9d5b-3a1f0c2b4d02"
)

// TestCredentialsAreReadAsTheLoginRole connects as baseveo-infra's baseveo_realtime does: a login
// that acts as another role by default, while auth only lets the login itself run its function.
func TestCredentialsAreReadAsTheLoginRole(t *testing.T) {
	databaseURL, pool, _ := setUp(t)
	const cleanUp = `
		DROP SCHEMA IF EXISTS auth CASCADE;
		DROP ROLE IF EXISTS realtime_tests_stream;
		DROP ROLE IF EXISTS realtime_tests_acting;`
	_, err := pool.Exec(t.Context(), cleanUp+`
		CREATE ROLE realtime_tests_acting NOLOGIN;
		CREATE ROLE realtime_tests_stream LOGIN PASSWORD 'realtime-tests-stream-password' IN ROLE realtime_tests_acting;
		ALTER ROLE realtime_tests_stream SET role = 'realtime_tests_acting';
		CREATE SCHEMA auth;
		CREATE FUNCTION auth.open_credentials(credential_ids uuid[]) RETURNS SETOF uuid LANGUAGE sql STABLE
			AS $$ SELECT id FROM unnest(credential_ids) AS id WHERE id = '`+openID+`' $$;
		REVOKE ALL ON FUNCTION auth.open_credentials(uuid[]) FROM PUBLIC;
		GRANT USAGE ON SCHEMA auth TO realtime_tests_stream;
		GRANT EXECUTE ON FUNCTION auth.open_credentials(uuid[]) TO realtime_tests_stream;`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), cleanUp)
		assert.NoError(t, err)
	})
	address, err := url.Parse(databaseURL)
	require.NoError(t, err)
	address.User = url.UserPassword("realtime_tests_stream", "realtime-tests-stream-password")
	credentials, err := postgres.NewCredentials(t.Context(), address.String())
	require.NoError(t, err)
	t.Cleanup(credentials.Close)

	open, err := credentials.OpenCredentials(t.Context(), []string{openID, closedID})
	require.NoError(t, err)
	first, firstErr := credentials.IsOpen(t.Context(), openID)
	second, secondErr := credentials.IsOpen(t.Context(), closedID)

	assert.Equal(t, map[string]bool{openID: true}, open)
	require.NoError(t, firstErr)
	require.NoError(t, secondErr)
	assert.True(t, first)
	assert.False(t, second)
}

func TestCredentialsWithoutAuthAreAnErrorAndNotAnAnswer(t *testing.T) {
	databaseURL, _, _ := setUp(t)
	credentials, err := postgres.NewCredentials(t.Context(), databaseURL)
	require.NoError(t, err)
	t.Cleanup(credentials.Close)

	_, err = credentials.IsOpen(t.Context(), openID)

	assert.Error(t, err)
}
