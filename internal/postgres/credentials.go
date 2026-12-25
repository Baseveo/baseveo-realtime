package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	credentialConnections = 4
	// arrivalConnections leaves one connection to the check of all connections: many pages
	// connecting at once must not delay it.
	arrivalConnections = credentialConnections - 1
)

// Credentials implements changes.CredentialChecker with auth.open_credentials, the only thing of
// auth's schema this service can use.
type Credentials struct {
	pool     *pgxpool.Pool
	arrivals chan struct{}
}

// NewCredentials returns a checker that connects as the user of databaseURL itself, the only one
// auth lets run the function, and not as the role that user acts as by default. It connects on
// first use, so that a project without auth's function still runs.
func NewCredentials(ctx context.Context, databaseURL string) (*Credentials, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	config.MinConns = 0
	config.MaxConns = credentialConnections
	config.AfterConnect = func(ctx context.Context, connection *pgx.Conn) error {
		if _, err := connection.Exec(ctx, "SET ROLE NONE"); err != nil {
			return fmt.Errorf("act as the login role: %w", err)
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create credentials pool: %w", err)
	}
	return &Credentials{pool: pool, arrivals: make(chan struct{}, arrivalConnections)}, nil
}

// Close closes the connections.
func (credentials *Credentials) Close() { credentials.pool.Close() }

// OpenCredentials returns those of ids that auth still accepts.
func (credentials *Credentials) OpenCredentials(ctx context.Context, ids []string) (map[string]bool, error) {
	rows, err := credentials.pool.Query(ctx, "SELECT open::text FROM auth.open_credentials($1::text[]::uuid[]) AS open", ids)
	if err != nil {
		return nil, fmt.Errorf("read open credentials: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("read open credentials: %w", err)
	}
	open := make(map[string]bool, len(found))
	for _, id := range found {
		open[id] = true
	}
	return open, nil
}

// IsOpen reports whether auth still accepts the credential id.
func (credentials *Credentials) IsOpen(ctx context.Context, id string) (bool, error) {
	select {
	case credentials.arrivals <- struct{}{}:
		defer func() { <-credentials.arrivals }()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	open, err := credentials.OpenCredentials(ctx, []string{id})
	return len(open) == 1, err
}
