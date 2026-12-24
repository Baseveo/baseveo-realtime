//go:build integration

package postgres_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/postgres"
)

type ignoringReceiver struct{}

func (ignoringReceiver) Dispatch(context.Context, changes.Change) {}
func (ignoringReceiver) Missed(context.Context)                   {}

func TestTheStreamIsReadyOnlyWhileItIsConnected(t *testing.T) {
	url, pool, _ := setUp(t)
	stream := postgres.NewStream(url, schema, slog.New(slog.DiscardHandler))
	ready := func() bool { return stream.Check(t.Context()) == nil }
	beforeStart := ready()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stream.Run(ctx, ignoringReceiver{})
	}()
	t.Cleanup(func() { cancel(); <-stopped })
	require.Eventually(t, ready, 5*time.Second, 10*time.Millisecond)

	_, err := pool.Exec(t.Context(), "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'baseveo_realtime_%' AND database = current_database()")

	require.NoError(t, err)
	assert.False(t, beforeStart)
	assert.Eventually(t, func() bool { return !ready() }, 5*time.Second, 5*time.Millisecond, "the cut was not noticed")
	assert.Eventually(t, ready, 10*time.Second, 10*time.Millisecond, "the stream did not come back")
	cancel()
	<-stopped
	assert.False(t, ready(), "a stopped stream is not ready")
}
