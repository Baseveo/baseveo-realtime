package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/baseveo/baseveo-realtime/internal/changes"
)

// Publication lists the tables whose changes are streamed. Projects add their tables to it.
const Publication = "baseveo_realtime"

const (
	statusInterval = 10 * time.Second
	firstRetry     = time.Second
	longestRetry   = 30 * time.Second
)

// Receiver is what the stream hands the committed changes to.
type Receiver interface {
	Dispatch(ctx context.Context, change changes.Change)
	// Missed is called when changes may have been lost, so clients know to read the data again:
	// once a connection starts streaming, or after a transaction too big to stream. Every change
	// committed after the call is dispatched, unless Missed is called again.
	Missed(ctx context.Context)
}

// Stream reads the changes of the publication through logical replication.
type Stream struct {
	url    string
	schema string
	logger *slog.Logger
	// firstRetry is the delay before the first reconnection; it then doubles up to longestRetry.
	firstRetry time.Duration
	// streaming is true while a connection streams changes.
	streaming atomic.Bool
}

// NewStream returns a stream of the tables of schema, read through the database at url. The
// database user needs the REPLICATION attribute.
func NewStream(url, schema string, logger *slog.Logger) *Stream {
	return &Stream{url: url, schema: schema, logger: logger, firstRetry: firstRetry}
}

// Check returns an error while changes are not streamed: before the first connection is ready,
// and from its loss until the next one is.
func (stream *Stream) Check(context.Context) error {
	if !stream.streaming.Load() {
		return errors.New("the replication stream is not connected")
	}
	return nil
}

// Run streams changes to receiver until ctx ends, reconnecting after failures. Each connection
// uses its own temporary slot, which Postgres drops with the connection: a stopped service
// leaves no slot holding back WAL. The price is that changes made while disconnected are lost,
// which receiver.Missed reports once the stream is back, never for an attempt that failed.
func (stream *Stream) Run(ctx context.Context, receiver Receiver) {
	retry := stream.firstRetry
	for {
		started := time.Now()
		err := stream.follow(ctx, receiver)
		if ctx.Err() != nil {
			return
		}
		// A connection that worked for a while is not part of a series of failures.
		if time.Since(started) > longestRetry {
			retry = stream.firstRetry
		}
		stream.logger.ErrorContext(ctx, "replication stream stopped, reconnecting", "error", err, "retry_in", retry)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
		}
		retry = min(retry*2, longestRetry)
	}
}

// follow runs one replication connection until it fails or ctx ends.
func (stream *Stream) follow(ctx context.Context, receiver Receiver) error {
	config, err := pgconn.ParseConfig(stream.url)
	if err != nil {
		return fmt.Errorf("parse database URL: %w", err)
	}
	config.RuntimeParams["replication"] = "database"
	connection, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return fmt.Errorf("connect for replication: %w", err)
	}
	defer func() {
		if err := connection.Close(context.Background()); err != nil {
			stream.logger.WarnContext(ctx, "close replication connection", "error", err)
		}
	}()

	// Slot names allow lowercase letters, digits and underscores only.
	slot := "baseveo_realtime_" + strings.ToLower(rand.Text())
	created, err := pglogrepl.CreateReplicationSlot(ctx, connection, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Temporary:      true,
		SnapshotAction: "NOEXPORT_SNAPSHOT",
	})
	if err != nil {
		return fmt.Errorf("create replication slot: %w", err)
	}
	position, err := pglogrepl.ParseLSN(created.ConsistentPoint)
	if err != nil {
		return fmt.Errorf("read slot position: %w", err)
	}
	err = pglogrepl.StartReplication(ctx, connection, slot, position, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names '" + Publication + "'"},
	})
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	stream.logger.InfoContext(ctx, "streaming changes", "slot", slot, "schema", stream.schema)
	// Only now: a client that reads again before the slot exists would miss what is written
	// between its read and the slot. The first connection counts too, as clients can subscribe
	// before it is ready.
	receiver.Missed(ctx)
	stream.streaming.Store(true)
	defer stream.streaming.Store(false)

	decoder := newDecoder(stream.schema)
	nextStatus := time.Now().Add(statusInterval)
	for {
		if !time.Now().Before(nextStatus) {
			// The slot is temporary, so confirming what was read is only to keep the server's
			// WAL from piling up and the connection from timing out.
			if err := pglogrepl.SendStandbyStatusUpdate(ctx, connection, pglogrepl.StandbyStatusUpdate{WALWritePosition: position}); err != nil {
				return fmt.Errorf("send status: %w", err)
			}
			nextStatus = time.Now().Add(statusInterval)
		}

		receiveContext, cancel := context.WithDeadline(ctx, nextStatus)
		raw, err := connection.ReceiveMessage(receiveContext)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && ctx.Err() == nil {
				continue
			}
			return fmt.Errorf("receive: %w", err)
		}

		switch message := raw.(type) {
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("replication error: %w", pgconn.ErrorResponseToPgError(message))
		case *pgproto3.CopyData:
			read, replyNow, err := stream.read(ctx, decoder, receiver, message.Data)
			if err != nil {
				return err
			}
			position = max(position, read)
			if replyNow {
				nextStatus = time.Time{}
			}
		}
	}
}

// read handles one replication message and returns the WAL position it reached, and whether
// the server asked for a status at once.
func (stream *Stream) read(ctx context.Context, decoder *decoder, receiver Receiver, data []byte) (pglogrepl.LSN, bool, error) {
	if len(data) == 0 {
		return 0, false, errors.New("empty replication message")
	}
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		keepalive, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return 0, false, fmt.Errorf("parse keepalive: %w", err)
		}
		return keepalive.ServerWALEnd, keepalive.ReplyRequested, nil
	case pglogrepl.XLogDataByteID:
		logData, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil {
			return 0, false, fmt.Errorf("parse WAL data: %w", err)
		}
		message, err := pglogrepl.Parse(logData.WALData)
		if err != nil {
			return 0, false, fmt.Errorf("parse logical message: %w", err)
		}
		released, err := decoder.handle(message)
		if err != nil {
			return 0, false, err
		}
		for _, change := range released.changes {
			receiver.Dispatch(ctx, change)
		}
		if released.dropped > 0 {
			stream.logger.WarnContext(ctx, "transaction too big to stream", "dropped_changes", released.dropped)
			receiver.Missed(ctx)
		}
		return logData.WALStart + pglogrepl.LSN(len(logData.WALData)), false, nil
	}
	return 0, false, nil
}
