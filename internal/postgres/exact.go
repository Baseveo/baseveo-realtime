package postgres

import "strings"

// exactTypeSQL gives, for a type read from the catalog, its entry in
// changes.TableInfo.ExactTypes: numeric or bigint, with [] for an array of them, or an empty
// string. It follows domains to their base
// type and arrays to their element, so that a domain over numeric, an array of such a domain or
// a domain over numeric[] are all found. typeOID is the catalog column holding the type, such as
// attribute.atttypid: the expression is written into catalog queries, never from a request.
func exactTypeSQL(typeOID string) string {
	return strings.ReplaceAll(`(WITH RECURSIVE resolved(type_oid, is_array) AS (
        SELECT TYPE_OID, false
        UNION ALL
        SELECT CASE WHEN step.typtype = 'd' THEN step.typbasetype ELSE step.typelem END,
               resolved.is_array OR step.typtype <> 'd'
        FROM resolved
        JOIN pg_catalog.pg_type AS step ON step.oid = resolved.type_oid
        WHERE step.typtype = 'd' OR (step.typcategory = 'A' AND step.typelem <> 0)
    )
    SELECT coalesce(max(
               CASE resolved.type_oid
                   WHEN 'pg_catalog.numeric'::regtype THEN 'numeric'
                   WHEN 'pg_catalog.int8'::regtype THEN 'bigint'
               END || CASE WHEN resolved.is_array THEN '[]' ELSE '' END), '')
    FROM resolved)`, "TYPE_OID", typeOID)
}
