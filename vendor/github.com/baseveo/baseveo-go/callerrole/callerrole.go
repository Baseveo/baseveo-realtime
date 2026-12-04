// Package callerrole runs work in Postgres as the caller of an API request: in its own
// transaction, switched to the caller's role, with the caller's identity readable by row
// level security policies through baseveo.user_id() and baseveo.role().
package callerrole

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Roles a request can run as. Services must never run a request as their own database user.
const (
	Anonymous     = "anon"
	Authenticated = "authenticated"
	Service       = "service_role"
)

// ErrUnknownRole reports a role outside the three API roles, or an authenticated caller without
// a user ID.
var ErrUnknownRole = errors.New("unknown caller role")

// Caller is who sends a request, as the gateway identified them.
type Caller struct {
	Role   string
	UserID string
}

// Check reports whether caller can run requests.
func (caller Caller) Check() error {
	switch caller.Role {
	case Anonymous, Service:
		return nil
	case Authenticated:
		if caller.UserID == "" {
			return fmt.Errorf("%w: authenticated without user ID", ErrUnknownRole)
		}
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrUnknownRole, caller.Role)
	}
}

// Run calls work in a new transaction running as caller, committed if work succeeds. Each
// statement is cancelled after statementTimeout. Settings are transaction-local, so nothing
// leaks to the next request through the pool.
func Run(ctx context.Context, pool *pgxpool.Pool, caller Caller, statementTimeout time.Duration, work func(pgx.Tx) error) error {
	if err := caller.Check(); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		// The role is one of three fixed names checked above; SET ROLE takes no parameter.
		if _, err := transaction.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{caller.Role}.Sanitize()); err != nil {
			return fmt.Errorf("switch role: %w", err)
		}
		if _, err := transaction.Exec(ctx,
			"SELECT set_config('request.role', $1, true), set_config('request.user_id', $2, true), set_config('statement_timeout', $3, true)",
			caller.Role, caller.UserID, fmt.Sprintf("%dms", statementTimeout.Milliseconds()),
		); err != nil {
			return fmt.Errorf("set request settings: %w", err)
		}
		return work(transaction)
	})
}
