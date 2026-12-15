package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// errProbed rolls back the transaction of a rights check once the answer is known.
var errProbed = errors.New("rights probed")

var extensions = []string{"broadcast", "presence"}

// Authorize reads caller's rights in the private channel topic from the policies of
// realtime.messages. It inserts one row per extension as service_role, which bypasses row level
// security, so the caller's SELECT policies have rows to judge; then, as the caller, it reads
// them back and tries to insert its own. Everything is rolled back.
func (catalog *Catalog) Authorize(ctx context.Context, caller callerrole.Caller, topic string) (channels.Rights, error) {
	var rights channels.Rights
	err := callerrole.Run(ctx, catalog.requests, caller, catalog.statementTimeout, func(transaction pgx.Tx) error {
		// callerrole switched to the caller's role; the probes are written as service_role.
		// The login role this pool connects as cannot write them itself: it can only switch
		// to the request roles. The caller's identity settings stay in place for the policies.
		if _, err := transaction.Exec(ctx, "SET LOCAL ROLE "+callerrole.Service); err != nil {
			return fmt.Errorf("switch to service_role for the probes: %w", err)
		}
		rows, err := transaction.Query(ctx,
			`INSERT INTO realtime.messages (topic, extension) SELECT $1, unnest($2::text[]) RETURNING id`, topic, extensions)
		if err != nil {
			return fmt.Errorf("insert probes: %w", err)
		}
		probes, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("insert probes: %w", err)
		}
		// The role is one of the three API roles callerrole checked.
		if _, err := transaction.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{caller.Role}.Sanitize()); err != nil {
			return fmt.Errorf("switch back to caller role: %w", err)
		}

		readable, err := readableExtensions(ctx, transaction, probes)
		if err != nil {
			return err
		}
		rights.ReceiveBroadcast, rights.ReceivePresence = readable["broadcast"], readable["presence"]
		if rights.SendBroadcast, err = mayInsert(ctx, transaction, topic, "broadcast"); err != nil {
			return err
		}
		if rights.SendPresence, err = mayInsert(ctx, transaction, topic, "presence"); err != nil {
			return err
		}
		return errProbed
	})
	if !errors.Is(err, errProbed) {
		return channels.Rights{}, fmt.Errorf("check channel rights: %w", err)
	}
	return rights, nil
}

// readableExtensions returns the extensions whose probe the caller's SELECT policies let through.
// A policy that fails, on a cast for example, lets nothing through.
func readableExtensions(ctx context.Context, transaction pgx.Tx, probes []string) (map[string]bool, error) {
	readable := map[string]bool{}
	err := inSavepoint(ctx, transaction, func(savepoint pgx.Tx) error {
		rows, err := savepoint.Query(ctx, "SELECT extension FROM realtime.messages WHERE id = ANY($1::uuid[])", probes)
		if err != nil {
			return err
		}
		found, err := pgx.CollectRows(rows, pgx.RowTo[string])
		for _, extension := range found {
			readable[extension] = true
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read probes: %w", err)
	}
	return readable, nil
}

// mayInsert reports whether the caller's INSERT policies accept a row for extension.
func mayInsert(ctx context.Context, transaction pgx.Tx, topic, extension string) (bool, error) {
	allowed := false
	err := inSavepoint(ctx, transaction, func(savepoint pgx.Tx) error {
		_, err := savepoint.Exec(ctx, "INSERT INTO realtime.messages (topic, extension) VALUES ($1, $2)", topic, extension)
		allowed = err == nil
		return err
	})
	if err != nil {
		return false, fmt.Errorf("try insert: %w", err)
	}
	return allowed, nil
}

// inSavepoint runs work in a savepoint, so that a refusal does not abort the transaction. A
// refusal returns nil; work has then recorded nothing.
func inSavepoint(ctx context.Context, transaction pgx.Tx, work func(pgx.Tx) error) error {
	savepoint, err := transaction.Begin(ctx)
	if err != nil {
		return fmt.Errorf("open savepoint: %w", err)
	}
	err = work(savepoint)
	if rollbackErr := savepoint.Rollback(ctx); rollbackErr != nil {
		return errors.Join(err, fmt.Errorf("roll back savepoint: %w", rollbackErr))
	}
	if isRefusal(err) {
		return nil
	}
	return err
}
