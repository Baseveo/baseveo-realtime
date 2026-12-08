// Package callerrole runs work in Postgres as the caller of an API request: in its own
// transaction, switched to the caller's role, with the caller's identity readable by row
// level security policies through baseveo.user_id(), baseveo.role(), baseveo.user_metadata()
// and baseveo.app_metadata().
package callerrole

import (
	"context"
	"encoding/json"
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

// ErrInvalidMetadata reports metadata or claims that are not a JSON object.
var ErrInvalidMetadata = errors.New("caller metadata must be a JSON object")

// Caller is who sends a request, as the gateway identified them.
type Caller struct {
	Role   string
	UserID string
	// UserMetadata and AppMetadata are the JSON objects of the caller's access token, or empty
	// for a caller without one. The user writes UserMetadata; only service_role writes AppMetadata.
	UserMetadata string
	AppMetadata  string
	// Claims are every claim of the caller's verified access token, as a JSON object, or empty
	// for a caller without one. Policies read them through baseveo.jwt() (decision 0023).
	Claims string
}

// Check reports whether caller can run requests.
func (caller Caller) Check() error {
	for _, metadata := range []string{caller.UserMetadata, caller.AppMetadata, caller.Claims} {
		if metadata != "" && !isJSONObject(metadata) {
			return ErrInvalidMetadata
		}
	}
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
			`SELECT set_config('request.role', $1, true), set_config('request.user_id', $2, true),
				set_config('request.user_metadata', $3, true), set_config('request.app_metadata', $4, true),
				set_config('request.claims', $5, true), set_config('statement_timeout', $6, true)`,
			caller.Role, caller.UserID, caller.UserMetadata, caller.AppMetadata, caller.Claims, fmt.Sprintf("%dms", statementTimeout.Milliseconds()),
		); err != nil {
			return fmt.Errorf("set request settings: %w", err)
		}
		return work(transaction)
	})
}

// isJSONObject reports whether value is a JSON object. Checking it here keeps a malformed value
// from failing every policy that reads it, with an error far from its cause.
func isJSONObject(value string) bool {
	var object map[string]json.RawMessage
	return json.Unmarshal([]byte(value), &object) == nil && object != nil
}
