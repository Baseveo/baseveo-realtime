// Package postgres streams row changes out of Postgres and answers, as each subscriber's role,
// whether they may see them.
package postgres

import (
	"cmp"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-go/migrate"
	"github.com/baseveo/baseveo-realtime/internal/changes"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Migrate creates the publication, recording applied files in realtime.schema_migrations.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	files, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return fmt.Errorf("open migrations: %w", err)
	}
	return migrate.Run(ctx, pool, migrate.Plan{
		Schema: "realtime",
		Files:  files,
		// Visibility checks run as anon, authenticated or service_role: they must exist first.
		EnsureRoles: true,
	})
}

// Catalog implements changes.Catalog on the exposed schema.
type Catalog struct {
	// requests connects as a login role that can only switch to the request roles: visibility
	// checks run there as the caller, with the project's policies, and a RESET ROLE in them
	// stops at it.
	requests *pgxpool.Pool
	// service connects as the owner, for the service's own catalog reads, which run no
	// project SQL.
	service          *pgxpool.Pool
	schema           string
	statementTimeout time.Duration
}

// NewCatalog returns the catalog of schema. Each visibility check is cancelled after statementTimeout.
func NewCatalog(requests, service *pgxpool.Pool, schema string, statementTimeout time.Duration) *Catalog {
	return &Catalog{requests: requests, service: service, schema: schema, statementTimeout: statementTimeout}
}

type describedColumn struct {
	name        string
	columnType  string
	keyPosition *int32
	published   bool
	exactType   string
	collation   string
}

// Describe reads the columns, primary key and publication of a table. It is read on every use,
// so schema changes apply at once.
func (catalog *Catalog) Describe(ctx context.Context, table string) (changes.TableInfo, error) {
	rows, err := catalog.service.Query(ctx, `
		SELECT attribute.attname,
		       format_type(attribute.atttypid, -1),
		       array_position(primary_index.indkey::int2[], attribute.attnum),
		       EXISTS (
		           SELECT FROM pg_catalog.pg_publication_tables AS published
		           WHERE published.pubname = $3 AND published.schemaname = $1 AND published.tablename = $2
		       ),
		       `+exactTypeSQL("attribute.atttypid")+`,
		       coalesce(quote_ident(collation_namespace.nspname) || '.' || quote_ident(own_collation.collname), '')
		FROM pg_catalog.pg_class AS relation
		JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = relation.relnamespace
		JOIN pg_catalog.pg_attribute AS attribute ON attribute.attrelid = relation.oid
		LEFT JOIN pg_catalog.pg_index AS primary_index
		       ON primary_index.indrelid = relation.oid AND primary_index.indisprimary
		JOIN pg_catalog.pg_type AS column_type ON column_type.oid = attribute.atttypid
		LEFT JOIN pg_catalog.pg_collation AS own_collation
		       ON own_collation.oid = attribute.attcollation AND attribute.attcollation <> column_type.typcollation
		LEFT JOIN pg_catalog.pg_namespace AS collation_namespace ON collation_namespace.oid = own_collation.collnamespace
		WHERE namespace.nspname = $1
		  AND relation.relname = $2
		  AND relation.relkind IN ('r', 'p')
		  AND attribute.attnum > 0
		  AND NOT attribute.attisdropped`,
		catalog.schema, table, Publication,
	)
	if err != nil {
		return changes.TableInfo{}, fmt.Errorf("describe table: %w", err)
	}
	columns, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (describedColumn, error) {
		var column describedColumn
		err := row.Scan(&column.name, &column.columnType, &column.keyPosition, &column.published, &column.exactType, &column.collation)
		return column, err
	})
	if err != nil {
		return changes.TableInfo{}, fmt.Errorf("describe table: %w", err)
	}
	if len(columns) == 0 {
		return changes.TableInfo{}, changes.ErrTableNotFound
	}

	info := changes.TableInfo{
		Name: table, Columns: map[string]string{}, Collations: map[string]string{}, ExactTypes: map[string]string{}, Published: columns[0].published,
	}
	var key []describedColumn
	for _, column := range columns {
		info.Columns[column.name] = column.columnType
		if column.exactType != "" {
			info.ExactTypes[column.name] = column.exactType
		}
		if column.collation != "" {
			info.Collations[column.name] = column.collation
		}
		if column.keyPosition != nil {
			key = append(key, column)
		}
	}
	slices.SortFunc(key, func(first, second describedColumn) int {
		return cmp.Compare(*first.keyPosition, *second.keyPosition)
	})
	for _, column := range key {
		info.Key = append(info.Key, column.name)
	}
	return info, nil
}

// MayRead reports whether role may select from table at all, row level security aside.
func (catalog *Catalog) MayRead(ctx context.Context, role, table string) (bool, error) {
	var allowed bool
	err := catalog.service.QueryRow(ctx,
		"SELECT has_schema_privilege($1, $2, 'USAGE') AND has_table_privilege($1, $3, 'SELECT')",
		role, catalog.schema, catalog.qualified(table),
	).Scan(&allowed)
	if err != nil {
		return false, fmt.Errorf("check table privilege: %w", err)
	}
	return allowed, nil
}

// SeesAllRows reports whether row level security hides no row of table from role: the table
// has it disabled, or the role has BYPASSRLS. An unknown role sees nothing.
func (catalog *Catalog) SeesAllRows(ctx context.Context, role, table string) (bool, error) {
	var seesAll bool
	err := catalog.service.QueryRow(ctx, `
		SELECT NOT relation.relrowsecurity OR member.rolbypassrls
		FROM pg_catalog.pg_class AS relation, pg_catalog.pg_roles AS member
		WHERE relation.oid = $1::text::regclass AND member.rolname = $2`,
		catalog.qualified(table), role,
	).Scan(&seesAll)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check row level security: %w", err)
	}
	return seesAll, nil
}

// Row reads the row as caller, so grants and row level security decide whether it is returned.
// A refusal, or a filter value the column's type rejects, means the caller does not see it.
func (catalog *Catalog) Row(ctx context.Context, caller callerrole.Caller, table changes.TableInfo, key []changes.Column, filters []changes.Filter) (json.RawMessage, bool, error) {
	conditions := make([]string, 0, len(key)+len(filters))
	var values parameters
	for _, column := range key {
		identity := changes.Filter{Column: column.Name, Operator: changes.Equal, Values: []string{column.Value}}
		conditions = append(conditions, values.compare(table, pgx.Identifier{"row_found", column.Name}.Sanitize(), identity))
	}
	for _, filter := range filters {
		conditions = append(conditions, values.compare(table, pgx.Identifier{"row_found", filter.Column}.Sanitize(), filter))
	}
	statement := rowStatement(catalog.qualified(table.Name), table, strings.Join(conditions, " AND "))

	var record json.RawMessage
	err := callerrole.Run(ctx, catalog.requests, caller, catalog.statementTimeout, func(transaction pgx.Tx) error {
		return transaction.QueryRow(ctx, statement, values...).Scan(&record)
	})
	switch {
	case errors.Is(err, pgx.ErrNoRows), isRefusal(err):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("read changed row: %w", err)
	}
	return record, true, nil
}

// KeyRecord builds the key as a JSON object, each value written as in a full record.
func (catalog *Catalog) KeyRecord(ctx context.Context, table changes.TableInfo, key []changes.Column) (json.RawMessage, error) {
	pairs := make([]string, 0, len(key))
	arguments := make([]any, 0, 2*len(key))
	for _, column := range key {
		arguments = append(arguments, column.Name, column.Value)
		pairs = append(pairs, keyPair(table, column.Name, len(arguments)))
	}
	var record json.RawMessage
	err := catalog.service.QueryRow(ctx, "SELECT jsonb_build_object("+strings.Join(pairs, ", ")+")", arguments...).Scan(&record)
	if err != nil {
		return nil, fmt.Errorf("build key record: %w", err)
	}
	return record, nil
}

// CheckFilter runs the comparison on the filter's own values, as caller, as Row will run it.
func (catalog *Catalog) CheckFilter(ctx context.Context, caller callerrole.Caller, table changes.TableInfo, filter changes.Filter) error {
	var values parameters
	first := values.cast(table, filter.Column, filter.Values[0])
	expressions := []string{values.compare(table, first, filter)}
	// Each value is also read on its own: a list stops at the first one that matches.
	for _, value := range filter.Values {
		expressions = append(expressions, values.cast(table, filter.Column, value)+" IS NOT NULL")
	}
	err := callerrole.Run(ctx, catalog.requests, caller, catalog.statementTimeout, func(transaction pgx.Tx) error {
		_, err := transaction.Exec(ctx, "SELECT "+strings.Join(expressions, ", "), values...)
		return err
	})
	var postgresError *pgconn.PgError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &postgresError):
	case strings.HasPrefix(postgresError.Code, dataExceptionClass), postgresError.Code == checkViolation:
		return changes.ErrFilterValue
	case postgresError.Code == undefinedOperator, postgresError.Code == insufficientPrivilege:
		return changes.ErrFilterType
	}
	return fmt.Errorf("check filter: %w", err)
}

// Matches compares values from the stream with the filters' values, as the columns' types
// compare them: "1.0" equals "1" for a numeric column.
func (catalog *Catalog) Matches(ctx context.Context, table changes.TableInfo, filters []changes.Filter, old map[string]string) (bool, error) {
	conditions := make([]string, 0, len(filters))
	var values parameters
	for _, filter := range filters {
		value, known := old[filter.Column]
		if !known {
			return false, nil
		}
		left := values.cast(table, filter.Column, value)
		// A column carries its collation, which decides the order of texts; a cast does not.
		if collation, own := table.Collations[filter.Column]; own {
			left += " COLLATE " + collation
		}
		conditions = append(conditions, values.compare(table, left, filter))
	}
	var matches bool
	err := catalog.service.QueryRow(ctx, "SELECT coalesce("+strings.Join(conditions, " AND ")+", false)", values...).Scan(&matches)
	switch {
	case isRefusal(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("compare filter value: %w", err)
	}
	return matches, nil
}

// rowStatement reads the row of qualifiedTable, aliased row_found, that conditions select, as
// a JSON object. When the table has exact numbers, its columns are listed so that those are
// read as text, which to_jsonb writes as strings, as rest does.
func rowStatement(qualifiedTable string, table changes.TableInfo, conditions string) string {
	if len(table.ExactTypes) == 0 {
		return fmt.Sprintf("SELECT to_jsonb(row_found) FROM %s AS row_found WHERE %s", qualifiedTable, conditions)
	}
	names := slices.Sorted(maps.Keys(table.Columns))
	columns := make([]string, 0, len(names))
	for _, name := range names {
		reference := pgx.Identifier{"row_found", name}.Sanitize()
		if exactType, exact := table.ExactTypes[name]; exact {
			reference = exactAsText(reference, exactType) + " AS " + pgx.Identifier{name}.Sanitize()
		}
		columns = append(columns, reference)
	}
	return fmt.Sprintf("SELECT to_jsonb(exact_row) FROM (SELECT %s FROM %s AS row_found WHERE %s) AS exact_row",
		strings.Join(columns, ", "), qualifiedTable, conditions)
}

// keyPair writes the name and the value of a key column for jsonb_build_object, from the
// parameters valueParameter-1 (name) and valueParameter (value as text). The value is cast to
// the column's type, so that an integer key is a JSON number as in a full record, and an exact
// number is then written as text, Postgres's own form of it.
func keyPair(table changes.TableInfo, column string, valueParameter int) string {
	value := fmt.Sprintf("CAST($%d::text AS %s)", valueParameter, table.Columns[column])
	if exactType, exact := table.ExactTypes[column]; exact {
		value = exactAsText(value, exactType)
	}
	return fmt.Sprintf("$%d::text, %s", valueParameter-1, value)
}

// exactAsText casts expression, of the exact number type exactType, to text, or to text[] for
// an array, whose NULL elements stay NULL.
func exactAsText(expression, exactType string) string {
	if strings.HasSuffix(exactType, "[]") {
		return "CAST(" + expression + " AS text[])"
	}
	return "CAST(" + expression + " AS text)"
}

func (catalog *Catalog) qualified(table string) string {
	return pgx.Identifier{catalog.schema, table}.Sanitize()
}

// comparisons gives the SQL operator of each filter operator but In.
var comparisons = map[changes.Operator]string{
	changes.Equal:          "=",
	changes.NotEqual:       "<>",
	changes.LessThan:       "<",
	changes.LessOrEqual:    "<=",
	changes.GreaterThan:    ">",
	changes.GreaterOrEqual: ">=",
}

// parameters collects the values of a statement while its SQL is written. A client's value
// only ever goes there, never in the SQL.
type parameters []any

// cast adds value and returns it as the column's type. The type comes from format_type in the
// catalog, never from a client.
func (values *parameters) cast(table changes.TableInfo, column, value string) string {
	*values = append(*values, value)
	return fmt.Sprintf("CAST($%d::text AS %s)", len(*values), table.Columns[column])
}

// compare writes the condition of filter on left, an SQL expression of the column's type.
func (values *parameters) compare(table changes.TableInfo, left string, filter changes.Filter) string {
	casts := make([]string, 0, len(filter.Values))
	for _, value := range filter.Values {
		casts = append(casts, values.cast(table, filter.Column, value))
	}
	if filter.Operator == changes.In {
		return left + " IN (" + strings.Join(casts, ", ") + ")"
	}
	return left + " " + comparisons[filter.Operator] + " " + casts[0]
}

const (
	insufficientPrivilege = "42501"
	// undefinedOperator is what a type without the comparison gives, such as json.
	undefinedOperator = "42883"
	// checkViolation is what a value outside a domain's constraint gives.
	checkViolation = "23514"
	// dataExceptionClass holds the errors of a value that does not fit a type, such as a
	// filter "id=eq.abc" on an integer column.
	dataExceptionClass = "22"
)

func isRefusal(err error) bool {
	var postgresError *pgconn.PgError
	if !errors.As(err, &postgresError) {
		return false
	}
	return postgresError.Code == insufficientPrivilege || strings.HasPrefix(postgresError.Code, dataExceptionClass)
}
