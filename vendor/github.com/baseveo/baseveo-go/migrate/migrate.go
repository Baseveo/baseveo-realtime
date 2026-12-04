// Package migrate applies the SQL migrations a Baseveo service embeds, and creates the roles
// and helper functions that services running requests as the caller's role rely on.
package migrate

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// lockKey is shared by every service: their migrations never run at the same time, so two
// services starting together on an empty database cannot both create the same role.
const lockKey = 7_301_412_000

//go:embed roles.sql
var rolesSQL string

// schemaPattern keeps the schema name safe to write into SQL and free of quoting surprises.
var schemaPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// ErrInvalidPlan reports a plan that cannot run, whatever the database.
var ErrInvalidPlan = errors.New("invalid migration plan")

// Plan describes the migrations of one service.
type Plan struct {
	// Schema holds the service's schema_migrations table, which records applied files.
	Schema string
	// Files holds the migrations at its root, as NNNN_name.sql; other files are ignored.
	Files fs.FS
	// EnsureRoles creates the anon, authenticated and service_role roles and the baseveo
	// helper functions before the migrations, for services that run requests as those roles.
	EnsureRoles bool
}

// Run applies, in file-name order, every migration of the plan not yet recorded. Everything
// runs in one transaction: either all pending migrations apply or none do.
func Run(ctx context.Context, pool *pgxpool.Pool, plan Plan) error {
	versions, err := Versions(plan)
	if err != nil {
		return err
	}
	table := pgx.Identifier{plan.Schema, "schema_migrations"}.Sanitize()

	return pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey); err != nil {
			return fmt.Errorf("take migration lock: %w", err)
		}
		if plan.EnsureRoles {
			if _, err := transaction.Exec(ctx, rolesSQL); err != nil {
				return fmt.Errorf("create roles: %w", err)
			}
		}
		if _, err := transaction.Exec(ctx, fmt.Sprintf(`
			CREATE SCHEMA IF NOT EXISTS %s;
			CREATE TABLE IF NOT EXISTS %s (
				version text PRIMARY KEY,
				applied_at timestamptz NOT NULL DEFAULT now()
			)`, pgx.Identifier{plan.Schema}.Sanitize(), table)); err != nil {
			return fmt.Errorf("create migrations table: %w", err)
		}

		for _, version := range versions {
			if err := apply(ctx, transaction, plan.Files, table, version); err != nil {
				return err
			}
		}
		return nil
	})
}

// Versions checks the plan and lists its migration files in the order they apply.
func Versions(plan Plan) ([]string, error) {
	if !schemaPattern.MatchString(plan.Schema) {
		return nil, fmt.Errorf("%w: schema %q must be lowercase letters, digits and underscores", ErrInvalidPlan, plan.Schema)
	}
	if plan.Files == nil {
		return nil, fmt.Errorf("%w: no migration files", ErrInvalidPlan)
	}
	entries, err := fs.ReadDir(plan.Files, ".")
	if err != nil {
		return nil, fmt.Errorf("list migrations: %w", err)
	}
	var versions []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			versions = append(versions, entry.Name())
		}
	}
	slices.Sort(versions)
	return versions, nil
}

func apply(ctx context.Context, transaction pgx.Tx, files fs.FS, table, version string) error {
	var applied bool
	if err := transaction.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM "+table+" WHERE version = $1)", version,
	).Scan(&applied); err != nil {
		return fmt.Errorf("check migration %s: %w", version, err)
	}
	if applied {
		return nil
	}

	statements, err := fs.ReadFile(files, version)
	if err != nil {
		return fmt.Errorf("read migration %s: %w", version, err)
	}
	// Exec without arguments uses the simple protocol, which accepts several statements.
	if _, err := transaction.Exec(ctx, string(statements)); err != nil {
		return fmt.Errorf("apply migration %s: %w", version, err)
	}
	if _, err := transaction.Exec(ctx, "INSERT INTO "+table+" (version) VALUES ($1)", version); err != nil {
		return fmt.Errorf("record migration %s: %w", version, err)
	}
	return nil
}
