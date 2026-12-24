package postgres

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/changes"
)

// attempt is how the fake server ends one replication connection.
type attempt int

const (
	refuseSlot attempt = iota
	refuseStart
	// interrupt starts the replication, then closes the connection.
	interrupt
	// follow starts the replication and keeps it open.
	follow
)

// journal records, in order, what the fake server and the receiver see.
type journal struct {
	mutex  sync.Mutex
	events []string
}

func (journal *journal) add(event string) {
	journal.mutex.Lock()
	defer journal.mutex.Unlock()
	journal.events = append(journal.events, event)
}

func (journal *journal) read() []string {
	journal.mutex.Lock()
	defer journal.mutex.Unlock()
	return append([]string(nil), journal.events...)
}

func (journal *journal) Dispatch(context.Context, changes.Change) { journal.add("change") }
func (journal *journal) Missed(context.Context)                   { journal.add("missed") }

func TestMissedIsReportedOnceTheReplicationHasStarted(t *testing.T) {
	tests := []struct {
		name     string
		attempts []attempt
		want     []string
	}{
		{
			// Clients may have subscribed and read their data before the first slot existed.
			name:     "first connection",
			attempts: []attempt{follow},
			want:     []string{"started", "missed"},
		},
		{
			name:     "failed first attempts",
			attempts: []attempt{refuseSlot, refuseStart, follow},
			want:     []string{"slot refused", "start refused", "started", "missed"},
		},
		{
			name:     "interruption, then failed attempts",
			attempts: []attempt{interrupt, refuseSlot, refuseStart, follow},
			want:     []string{"started", "missed", "slot refused", "start refused", "started", "missed"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			events := &journal{}
			stream := NewStream(fakeServer(t, events, test.attempts), "public", slog.New(slog.DiscardHandler))
			stream.firstRetry = time.Millisecond
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				stream.Run(ctx, events)
			}()

			assert.Eventually(t, func() bool { return len(events.read()) >= len(test.want) }, 5*time.Second, time.Millisecond)
			cancel()
			<-stopped

			assert.Equal(t, test.want, events.read())
		})
	}
}

// fakeServer speaks just enough of the replication protocol to run attempts, one per
// connection, the last one again if the stream comes back, and returns its URL.
func fakeServer(t *testing.T, events *journal, attempts []attempt) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() {
		for {
			connection, err := listener.Accept()
			if errors.Is(err, net.ErrClosed) {
				served <- nil
				return
			}
			if err != nil {
				served <- err
				return
			}
			replicating, err := serve(connection, events, attempts)
			if err = errors.Join(err, connection.Close()); err != nil {
				served <- err
				return
			}
			if replicating && len(attempts) > 1 {
				attempts = attempts[1:]
			}
		}
	}()
	t.Cleanup(func() {
		assert.NoError(t, listener.Close())
		assert.NoError(t, <-served)
	})
	return "postgres://realtime@" + listener.Addr().String() + "/postgres?sslmode=disable"
}

// serve runs the first of attempts on connection. It reports false for a connection that only
// carries a cancel request, which pgconn sends when it gives up on another one.
func serve(connection net.Conn, events *journal, attempts []attempt) (bool, error) {
	server := pgproto3.NewBackend(connection, connection)
	opening, err := server.ReceiveStartupMessage()
	if err != nil {
		return false, err
	}
	if _, isCancel := opening.(*pgproto3.CancelRequest); isCancel {
		return false, nil
	}
	planned := attempts[0]
	server.Send(&pgproto3.AuthenticationOk{})
	server.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := server.Flush(); err != nil {
		return true, err
	}
	for {
		message, err := server.Receive()
		if err != nil {
			// The client left.
			return true, nil
		}
		command, isQuery := message.(*pgproto3.Query)
		if !isQuery {
			continue
		}
		creating := strings.HasPrefix(command.String, "CREATE_REPLICATION_SLOT")
		switch {
		case creating && planned == refuseSlot:
			events.add("slot refused")
			refuse(server)
		case creating:
			sendSlot(server)
		case planned == refuseStart:
			events.add("start refused")
			refuse(server)
		default:
			// Recorded before the client can know: what it reports comes after.
			events.add("started")
			server.Send(&pgproto3.CopyBothResponse{})
		}
		if err := server.Flush(); err != nil {
			return true, err
		}
		if !creating && planned == interrupt {
			return true, nil
		}
	}
}

func refuse(server *pgproto3.Backend) {
	server.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "53400", Message: "refused by the test"})
	server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
}

func sendSlot(server *pgproto3.Backend) {
	var fields []pgproto3.FieldDescription
	for _, name := range []string{"slot_name", "consistent_point", "snapshot_name", "output_plugin"} {
		fields = append(fields, pgproto3.FieldDescription{Name: []byte(name), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1})
	}
	server.Send(&pgproto3.RowDescription{Fields: fields})
	server.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("slot"), []byte("0/1"), nil, []byte("pgoutput")}})
	server.Send(&pgproto3.CommandComplete{CommandTag: []byte("CREATE_REPLICATION_SLOT")})
	server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
}
