package callerrole

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrUnsafeLoginRole reports a request pool whose database user can do more than switch to the
// three request roles.
var ErrUnsafeLoginRole = errors.New("the database user for requests must be a NOINHERIT login role, member of anon, authenticated and service_role and of nothing else")

// loginRoleQuery describes the user of the connection: its attributes, the request roles it
// cannot switch to, the other roles it belongs to (directly or not, pg_database_owner included
// when it owns the database), and whether it owns schemas or relations.
const loginRoleQuery = `
SELECT member.rolname::text,
       member.rolsuper, member.rolbypassrls, member.rolinherit, member.rolreplication,
       member.rolcreaterole, member.rolcreatedb,
       ARRAY(SELECT name FROM unnest(ARRAY['anon', 'authenticated', 'service_role']) AS name
             WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = name)
                OR NOT pg_has_role(member.oid, name, 'SET')
             ORDER BY name),
       ARRAY(SELECT other.rolname::text FROM pg_catalog.pg_roles AS other
             WHERE other.oid <> member.oid
               AND other.rolname NOT IN ('anon', 'authenticated', 'service_role')
               AND pg_has_role(member.oid, other.oid, 'MEMBER')
             ORDER BY 1),
       EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspowner = member.oid)
           OR EXISTS (SELECT FROM pg_catalog.pg_class WHERE relowner = member.oid)
FROM pg_catalog.pg_roles AS member
WHERE member.rolname = current_user`

// CheckLoginRole verifies that pool connects as a user that can reach nothing but the three
// request roles. Requests run SQL that a project writes, in its policies and functions: a
// RESET ROLE there returns to this user, so it must not own the project's data nor belong to
// the role that does. Services call it at start-up and refuse to serve otherwise.
func CheckLoginRole(ctx context.Context, pool *pgxpool.Pool) error {
	var (
		name                                                       string
		superuser, bypassesRLS, inherits, replicates, createsRoles bool
		createsDatabases, ownsObjects                              bool
		missingRoles, otherRoles                                   []string
	)
	err := pool.QueryRow(ctx, loginRoleQuery).Scan(
		&name, &superuser, &bypassesRLS, &inherits, &replicates, &createsRoles, &createsDatabases,
		&missingRoles, &otherRoles, &ownsObjects,
	)
	if err != nil {
		return fmt.Errorf("read the login role: %w", err)
	}

	var problems []string
	for _, attribute := range []struct {
		present bool
		problem string
	}{
		{superuser, "a superuser"},
		{bypassesRLS, "BYPASSRLS"},
		{inherits, "INHERIT (it must be NOINHERIT)"},
		{replicates, "REPLICATION"},
		{createsRoles, "CREATEROLE"},
		{createsDatabases, "CREATEDB"},
		{ownsObjects, "the owner of schemas or tables"},
	} {
		if attribute.present {
			problems = append(problems, attribute.problem)
		}
	}
	if len(missingRoles) > 0 {
		problems = append(problems, "not a member of "+strings.Join(missingRoles, ", "))
	}
	if len(otherRoles) > 0 {
		problems = append(problems, "a member of "+strings.Join(otherRoles, ", "))
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: %s is %s", ErrUnsafeLoginRole, name, strings.Join(problems, "; "))
	}
	return nil
}
