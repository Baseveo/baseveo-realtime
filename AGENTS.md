# baseveo-realtime

Baseveo Go service: Postgres row changes pushed over WebSocket to authorized subscribers. Protocol and configuration in `README.md`.

## Commands

- `make test`: unit tests (`go test -race ./...`), without database or network
- `make test-integration`: catalog and replication stream on a real Postgres (`BASEVEO_REALTIME_TEST_DATABASE_URL`, throwaway database with `wal_level=logical`, as a superuser)
- `make lint`: golangci-lint v2; `golangci-lint run --build-tags integration ./...` to include the integration tests
- `make check`: lint, unit tests and build, to run before handing in a change
- End-to-end (`.github/workflows/e2e.yml`): pull requests and manual runs use the shared source stack workflow pinned in this repository.
- CI (`.github/workflows/check.yml`, on every push to `main` and every pull request): lint, `make test build`, then `make test-integration` on a throwaway Postgres 18 (`wal_level=logical`)
- DCO (`.github/workflows/dco.yml`, on every pull request): fails if a commit is not signed off by its own author; rules in `CONTRIBUTING.md` of `Baseveo/.github`
- Security (`.github/workflows/security.yml`, on every push to `main`, every pull request and every Monday): govulncheck, gitleaks on the whole history and zizmor on the workflows, through the workflow shared in `Baseveo/.github` and pinned to one of its commits; false positives of gitleaks go in `.gitleaksignore`
- Release (`.github/workflows/release.yml`, on every `v*.*.*` tag): amd64 and arm64 image pushed to `ghcr.io/baseveo/baseveo-realtime`

## Structure

- `internal/changes`: domain. `Session` (one connection: identity, subscriptions, send queue, detailed errors in the shared format), `Hub` (distributes a change to the sessions that can see it), `Catalog` and `TokenVerifier` interfaces. `filter.go` reads the filters of a subscription. `credentials.go` ends the connections of server-rendered applications with their session
- `internal/postgres`: `Stream` (logical replication, temporary slot, reconnection), `decoder` (pgoutput messages into `changes.Change`, held until commit), `Catalog` (catalog, privileges, rereading the row with the subscriber's role through `callerrole`), publication migration, `Credentials` (whether the sessions of server-rendered applications are open, through auth's function)
- `internal/channels`: broadcasts and presence between the clients of a channel, in the memory of one instance
- `internal/socket`: WebSocket handshake, identity passed by the gateway, read and write loops
- `internal/accesstoken`: verifying access tokens with the public keys (baseveo-go's `accesstoken` package), same rules as the gateway, plus expiry, and the audience of realtime tokens
- `internal/health`: `GET /healthz`, with the version the service was built as; `GET /readyz` comes from baseveo-go's `readiness`
- `internal/config`: environment variables

## Security rules not to break

- An INSERT or an UPDATE is only sent after rereading the row with the subscriber's role (`callerrole.Run`): never from the stream's values, which ignore RLS. A refusal from Postgres means "invisible".
- A delete only carries the primary key, and only to roles that have `SELECT` on the table. `old_record` only ever contains the key.
- A delete filter with any condition outside the primary key only applies to a role that RLS does not restrict on the table (`Catalog.SeesAllRows`): for the others, it would act as an oracle on the old values of hidden rows.
- Filter values reach Postgres as parameters, and the SQL operator comes from a fixed table (`comparisons`): nothing a client wrote goes in a statement. `CheckFilter` runs as the caller, after the `SELECT` check.
- A refused or expired token drops the connection back to the API key's role, never the other way around.
- A connection signed in with a realtime token must stop with its session. Every message to it carries the confirmation it was sent under (`Outgoing`), and `MayDeliver` is asked right before each write. A check that fails or comes late counts as "not open".
- Internal schemas (`auth`, `storage`, `realtime`, `baseveo`…) are never broadcast: the decoder ignores everything that is not in `DB_SCHEMA`.
- A slow client is disconnected rather than slowing down the others.
- A table's columns are only listed in an error (`unknown_column`) after the `SELECT` check: a role without read privilege does not learn the table's schema.

## Conventions

- Imports grouped as stdlib, external, then `github.com/baseveo`.
- Table-driven tests with testify, Arrange-Act-Assert; the domain's unit tests use the fakes in `internal/changes/fakes_test.go`.
- A new migration is a new `NNNN_name.sql` file; never change a migration that has already shipped.
- `github.com/baseveo/baseveo-go` (migrations, `callerrole`) is vendored in `vendor/`: after a new tag, `go get github.com/baseveo/baseveo-go@<tag> && go mod tidy && go mod vendor`.
- Every route except `GET /healthz` and `GET /readyz` registers on the `api` mux, wrapped by `gatewayauth` (baseveo-go): nothing else on the root mux, otherwise the route accepts identity headers from anyone.
- `internal/accesstoken` applies the same checks as the gateway's verifier, on the same baseveo-go package: a change to the rules goes into both.
