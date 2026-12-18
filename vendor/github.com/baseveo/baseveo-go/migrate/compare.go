package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrChanged reports a migration whose file no longer holds the content that was applied.
	// Run applies nothing then: the fix is to put the applied content back and write the change
	// in a new migration.
	ErrChanged = errors.New("an applied migration was changed")
	// ErrPlanChanged reports pending migrations that differ from Plan.Expected: Run applies
	// nothing, and the batch has to be shown and confirmed again.
	ErrPlanChanged = errors.New("the pending migrations are no longer the confirmed ones")
)

// Migration names a migration file and the SHA-256 digest of its content.
type Migration struct {
	Version string
	Digest  string
}

// Digest is the lowercase hexadecimal SHA-256 of a migration's content, as Run records it.
func Digest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// State says how a migration file compares with what the database recorded.
type State string

const (
	// StatePending is a file the database has not applied.
	StatePending State = "pending"
	// StateApplied is a file applied with the same content.
	StateApplied State = "applied"
	// StateUnverified is a file applied before digests were recorded: nothing proves which
	// content was applied, and Run never records one afterwards.
	StateUnverified State = "unverified"
	// StateChanged is a file whose content differs from the applied one.
	StateChanged State = "changed"
	// StateMissing is an applied migration whose file is gone.
	StateMissing State = "missing"
)

// Entry is the state of one migration: files first, in the order they apply, then the applied
// migrations that have no file.
type Entry struct {
	Version string
	State   State
	// Digest is the file's, empty for a missing file.
	Digest string
	// RecordedDigest is the applied content's, empty when the database recorded none.
	RecordedDigest string
}

// Querier is what Status reads with: a pool, a connection or a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Status compares the plan's files with what the database recorded, without writing anything
// and without the migration lock: a diagnostic, which Run checks again under the lock.
func Status(ctx context.Context, database Querier, plan Plan) ([]Entry, error) {
	files, _, err := read(plan)
	if err != nil {
		return nil, err
	}
	recorded, err := readRecorded(ctx, database, plan.Schema)
	if err != nil {
		return nil, err
	}
	return compare(files, recorded), nil
}

// record is one row of schema_migrations; digest is empty for a row written before digests.
type record struct {
	version string
	digest  string
}

// read lists the plan's files with their digests, and keeps their content: Run executes the
// very bytes it compared.
func read(plan Plan) ([]Migration, map[string][]byte, error) {
	versions, err := Versions(plan)
	if err != nil {
		return nil, nil, err
	}
	migrations := make([]Migration, 0, len(versions))
	contents := make(map[string][]byte, len(versions))
	for _, version := range versions {
		content, err := fs.ReadFile(plan.Files, version)
		if err != nil {
			return nil, nil, fmt.Errorf("read migration %s: %w", version, err)
		}
		migrations = append(migrations, Migration{Version: version, Digest: Digest(content)})
		contents[version] = content
	}
	return migrations, contents, nil
}

// readRecorded reads schema_migrations, which may not exist yet, or may predate the sha256
// column.
func readRecorded(ctx context.Context, database Querier, schema string) ([]record, error) {
	table := pgx.Identifier{schema, "schema_migrations"}.Sanitize()
	var exists, hasDigests bool
	if err := database.QueryRow(ctx, `
		SELECT to_regclass($1) IS NOT NULL,
		       EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
		               WHERE attrelid = to_regclass($1) AND attname = 'sha256' AND NOT attisdropped)`,
		table,
	).Scan(&exists, &hasDigests); err != nil {
		return nil, fmt.Errorf("look for the applied migrations: %w", err)
	}
	if !exists {
		return nil, nil
	}
	digest := "NULL::text"
	if hasDigests {
		digest = "sha256"
	}
	rows, err := database.Query(ctx, "SELECT version, "+digest+" FROM "+table)
	if err != nil {
		return nil, fmt.Errorf("read the applied migrations: %w", err)
	}
	defer rows.Close()
	var recorded []record
	for rows.Next() {
		var version string
		var digest *string
		if err := rows.Scan(&version, &digest); err != nil {
			return nil, fmt.Errorf("read the applied migrations: %w", err)
		}
		row := record{version: version}
		if digest != nil {
			row.digest = *digest
		}
		recorded = append(recorded, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the applied migrations: %w", err)
	}
	return recorded, nil
}

func compare(files []Migration, recorded []record) []Entry {
	applied := make(map[string]record, len(recorded))
	for _, row := range recorded {
		applied[row.version] = row
	}
	entries := make([]Entry, 0, len(files)+len(recorded))
	for _, file := range files {
		entry := Entry{Version: file.Version, Digest: file.Digest, State: StatePending}
		if row, found := applied[file.Version]; found {
			delete(applied, file.Version)
			entry.RecordedDigest = row.digest
			switch row.digest {
			case "":
				entry.State = StateUnverified
			case file.Digest:
				entry.State = StateApplied
			default:
				entry.State = StateChanged
			}
		}
		entries = append(entries, entry)
	}
	missing := make([]string, 0, len(applied))
	for version := range applied {
		missing = append(missing, version)
	}
	slices.Sort(missing)
	for _, version := range missing {
		entries = append(entries, Entry{Version: version, State: StateMissing, RecordedDigest: applied[version].digest})
	}
	return entries
}

// checkExpected refuses pending migrations that are not exactly the confirmed ones.
func checkExpected(pending, expected []Migration) error {
	pendingDigests := make(map[string]string, len(pending))
	for _, migration := range pending {
		pendingDigests[migration.Version] = migration.Digest
	}
	var problems []string
	confirmed := make(map[string]bool, len(expected))
	for _, migration := range expected {
		confirmed[migration.Version] = true
		digest, found := pendingDigests[migration.Version]
		switch {
		case !found:
			problems = append(problems, migration.Version+" is no longer pending")
		case digest != migration.Digest:
			problems = append(problems, migration.Version+" changed")
		}
	}
	for _, migration := range pending {
		if !confirmed[migration.Version] {
			problems = append(problems, migration.Version+" was not confirmed")
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: %s", ErrPlanChanged, strings.Join(problems, "; "))
	}
	return nil
}
