# baseveo-realtime

Postgres row changes pushed over WebSocket to the clients allowed to see those rows. Reads logical replication (`pgoutput`) and checks each change with each subscriber's role: privileges and RLS decide, as for the REST API. Also relays messages between clients of the same channel (broadcast) and the state of connected clients (presence), in public or private channels whose access is decided by RLS policies.

Part of [Baseveo](https://github.com/Baseveo), an open source backend-as-a-service platform.

## Making a table realtime

Only tables in the `baseveo_realtime` publication (created empty at startup) are broadcast, and they need a primary key:

```sql
ALTER PUBLICATION baseveo_realtime ADD TABLE public.notes;
-- Optional: to filter deletes on a column other than the key (only for
-- a subscriber that RLS does not restrict, see below)
ALTER TABLE public.notes REPLICA IDENTITY FULL;
```

A subscriber receives a change if their role has `SELECT` on the table and, for an INSERT or an UPDATE, if RLS lets them read the row. Policies see the subscriber as the REST API does: `baseveo.user_id()`, `baseveo.role()`, and `baseveo.user_metadata()`, `baseveo.app_metadata()`, `baseveo.jwt()`, `baseveo.aal()` and `baseveo.is_anonymous()` read from their token, until they send a new one. A deleted row can no longer be reread: a delete is sent, key only, to roles that have `SELECT` on the table.

A filter on a delete compares the old value carried by the stream, which RLS does not protect. On a table where RLS is enabled, a role that does not bypass it (everything except `service_role`) therefore only receives a filtered delete if every condition is on the primary key: otherwise each message would tell it whether a row it cannot read had that value. A `DELETE` subscription with a condition outside the key is refused in that case (`invalid_filter`); a `*` subscription with one receives its INSERTs and UPDATEs, but not the deletes.

## Public channels

With `PUBLIC_CHANNELS=true`, the default, any client holding the anon key can join any public channel, send to it and receive from it: a public channel carries no access check. Use private channels for anything that is not meant for every visitor, or set `PUBLIC_CHANNELS=false`.

## Private channels

A channel joined with `"private": true` is only open to clients that the RLS policies of `realtime.messages` let through. The `SELECT` policy grants the right to receive, the `INSERT` policy (`WITH CHECK`) the right to send, for each `extension`: `broadcast` or `presence`. Without a policy, a private channel is closed to `anon` and `authenticated`; `service_role` enters everywhere.

```sql
-- Each user receives and sends in their own room, and shares their presence there.
CREATE POLICY "own room: receive" ON realtime.messages FOR SELECT TO authenticated
    USING (topic = 'room:' || baseveo.user_id());
CREATE POLICY "own room: send" ON realtime.messages FOR INSERT TO authenticated
    WITH CHECK (topic = 'room:' || baseveo.user_id());
```

Permissions are read when joining the channel and read again on each identity change (`auth`, expired token): a channel that is no longer readable is closed (`channel_access_revoked`). A right removed in the database without an identity change applies on the next `join`. The table stays empty: the service inserts test rows into it in a transaction that it rolls back.

## SQL interface

From 1.0.0, what this section lists keeps working within a major version: policies may rely on it. Anything else in the `realtime` schema is internal and may change, including the other columns of `realtime.messages`. The roles and the `baseveo.*` functions are listed in the README of `baseveo-rest`.

- The `topic` and `extension` columns of `realtime.messages`, which the policies of private channels read.
- The `baseveo_realtime` publication, to which a project adds the tables it follows.

## Protocol

Connection through the gateway: `ws://<project>/realtime/v1/websocket?apikey=<key>` (browsers cannot set a header on the handshake). Text JSON messages, 64 KiB at most.

Client to server:

```json
{"type": "auth", "access_token": "<user JWT, or \"\" to sign out>"}
{"type": "subscribe", "id": "1", "table": "notes", "event": "*", "filter": "owner=eq.42"}
{"type": "unsubscribe", "id": "1"}
{"type": "join", "id": "2", "topic": "room:42", "private": false, "self": false, "presence_key": "alice"}
{"type": "broadcast", "id": "2", "event": "typing", "payload": {"user": "alice"}, "ref": "8"}
{"type": "track", "id": "2", "payload": {"status": "online"}, "ref": "9"}
{"type": "untrack", "id": "2"}
{"type": "leave", "id": "2"}
{"type": "ping", "ref": "7"}
```

Subscription: `event` is `*` (default), `INSERT`, `UPDATE` or `DELETE`. `filter` is optional: see "Filters".

Channel: `topic` from 1 to 255 bytes; a public channel and a private channel with the same `topic` are distinct. `self` sends the sender's own broadcasts back to them. `presence_key` (optional, random otherwise) groups the presences of the same client across several connections. `payload` is a JSON object, `{}` by default; a presence is 4 KiB at most. A `broadcast`, `track` or `untrack` that carries a `ref` receives `ack {id, ref}`; an error on a channel message also carries its `ref`.

Subscriptions and channels share `id`s (1 to 64 characters) and the limit of 100 per connection. A client sends at most 100 messages per second; beyond that, the message is dropped and the server answers `rate_limited`.

Server to client: `subscribed`, `unsubscribed`, `joined {id, presence_key}`, `left`, `ack {id, ref}`, `authenticated {role, expires_at}`, `pong {ref}`, `error {id?, code, reason?, message, parameter?, position?, expected?}` (see "Errors"), and

```json
{"type": "broadcast", "id": "2", "event": "typing", "payload": {"user": "alice"}}
{"type": "presence_state", "id": "2", "state": {"alice": [{"presence_ref": "…", "payload": {"status": "online"}}]}}
{"type": "presence_diff", "id": "2", "joins": {"bob": [{"presence_ref": "…", "payload": {}}]}, "leaves": {}}
```

`presence_state` arrives after `joined` and after any gain of the right to see presence; `presence_diff` then gives each arrival and departure. A `track` that replaces a presence announces it in `leaves` and the new one in `joins`. For row changes:

```json
{"type": "change", "id": "1", "table": "notes", "event": "UPDATE",
 "record": {"id": "1", "title": "..."}, "old_record": null, "commit_timestamp": "2026-12-04T10:00:00.123Z"}
```

- `record` is the row as the subscriber reads it at send time, `null` for a delete. If a later transaction has already deleted it, the change is not sent.
- `old_record` only contains the old primary key, when the change deleted or modified it.
- Values have the same JSON form as in rest: `numeric` and `bigint` values, keys included, are strings with their exact digits (`"19.90"`, `"1"` for the `bigint` key above), as its ["Numbers"](https://github.com/Baseveo/baseveo-rest#numbers) section explains; `integer` and floats stay numbers. A `filter` on such a column still compares numbers: `amount=eq.150` matches `"150.00"`.
- A client that is too slow (256 messages pending) is disconnected with code 1013.

### Filters

`filter` is one condition, `column=operator.value`, or a list of at most 10 that must all hold:

```json
{"type": "subscribe", "id": "1", "table": "orders", "filter": "amount=gt.100"}
{"type": "subscribe", "id": "2", "table": "orders", "filter": ["amount=gte.100", "amount=lt.500", "status=in.(new,paid)"]}
```

| Operator | Keeps the rows whose column is |
| --- | --- |
| `eq`, `neq` | equal to the value, different from it |
| `lt`, `lte`, `gt`, `gte` | less than the value, at most, greater, at least |
| `in` | one of 1 to 100 values: `in.(1,2,3)`. As in rest, double quotes protect a value's commas, and between them `\"` is a quote and `\\` a backslash: `in.("a,b","say \"hi\"")` |

- Postgres compares, as the column's type: numbers, dates, times, texts (in the column's collation), booleans, `uuid`, enums (in their own order), and any other type that has the operator. `json` has none: `unsupported_column_type`.
- The value must be one the type accepts, or the subscription is refused (`invalid_filter_value`): `id=eq.abc` on an integer.
- A `NULL` column matches no filter, not even `neq`. An empty string is a value like any other: `title=eq.` keeps empty titles, not `NULL` ones.
- An INSERT or an UPDATE is compared with the row as the subscriber reads it at send time. When an update makes a row stop matching, nothing is sent.
- Deletes follow the rule of "Making a table realtime": under RLS, every condition must be on the primary key.
- Subscriptions of the same user with the same `filter` share one query per change; each different one adds a query.

### Pages of server-rendered applications

The page of a server-rendered application has no access token. Its application asks auth for a realtime token (`POST /auth/v1/realtime-token`), valid for 5 minutes, and the page sends it in the same `auth` message. The guide is [Server rendering](https://baseveo.com/docs/guides/server-rendering/). Unlike an access token, it stops with the session it was made for:

- The service checks that the session's credential is still open when the token arrives, then checks those of all pages together every 2 seconds, with a 2-second limit.
- After a sign-out, a ban, a deletion, a password change or a second factor, the connection is closed with code **4001**. The page asks its application for a new token, then connects again.
- When the last successful check began 4 seconds ago or more, the connection is closed with code **1013**: connect again later. The messages still queued for it are dropped.
- **Nothing protected is sent more than 5 seconds after the session ended**, even to a client that reads slowly.
- Send a new token before the old one expires. The same page loses nothing by it. Without one, the connection goes back to its API key's role, as with an access token.
- A page that sends the token of another session, or signs out, may get `changes_missed`: messages still queued under the previous session were dropped.
- The token goes in the `auth` message only. The gateway refuses it on the handshake and on every other service.

Connections with an access token keep their rights until the token expires, as before.

### Errors

Errors follow the format shared by the Baseveo services (`{"error", "message"}` plus optional fields), with one difference: in a WebSocket `error` message, the broad case is in `code` (the protocol had it first), not in `error`. Optional fields, present only when they have a value: `reason` (precise case), `parameter` (message field involved), `position` (character of the message where JSON parsing failed, starting at 1) and `expected` (accepted values). An unknown field in a message is refused.

| `code` | `reason` |
| --- | --- |
| `invalid_message` | `invalid_json`, `unknown_type`, `unknown_field`, `invalid_field_type`, `invalid_id`, `invalid_event`, `missing_table`, `invalid_topic`, `invalid_presence_key`, `invalid_payload`, `payload_too_large` |
| `not_found` | `unknown_table`, `unknown_subscription`, `unknown_channel` |
| `table_not_published`, `no_primary_key` | only for a role that has `SELECT`: the others receive `permission_denied` |
| `invalid_filter` | `invalid_filter_syntax`, `unsupported_operator` (operators in `expected`), `malformed_list`, `too_many_conditions`, `too_many_values`, `invalid_filter_value`, `unsupported_column_type`, `unknown_column` (the table's columns in `expected`, only for a role that has `SELECT`), `delete_filter_outside_key` (primary key in `expected`) |
| `permission_denied` | `insufficient_privilege`, `public_channels_disabled`, `channel_access_denied`, `channel_access_revoked` (the channel is closed), `broadcast_not_allowed`, `presence_not_allowed` |
| `duplicate_id`, `too_many_subscriptions`, `rate_limited` | |
| `internal_error` | on a private channel: unreadable policies; the channel is not opened, or closed if it was |
| `invalid_token` | `invalid_token`, `token_expired` (refresh the session and send another `auth`), `session_ended` (the session of a realtime token is over: ask the application for a new one); in all cases the connection falls back to the API key's role |
| `token_expired` | token expired during the connection: the connection falls back to the API key's role; send another `auth` |
| `changes_missed` | changes may have been lost: reread the data (see below) |

Except for the case above, `changes_missed` goes to every connection, whatever its subscriptions, in two cases: the change stream has just started or resumed, or a transaction was too big to stream. The stream is then already running, so data read after this message, plus the changes that follow, is complete. A change can be in both: apply it by primary key. Nothing is sent while the stream is down or when a reconnection attempt fails; those are in the service's logs. The message does not say which changes were lost, and does not cover the messages of channels.

The handshake answers in JSON, in the services' HTTP error format (`error` / `reason`): `unauthorized` / `missing_identity` (401), `invalid_token` / `token_expired` (401), `upgrade_required` / `not_a_websocket` or `unsupported_websocket_version` (426, only version 13 is accepted), `invalid_handshake` / `missing_websocket_key` (400), `not_found` / `unknown_route` (404) and `method_not_allowed` (405, with `Allow`).

## Configuration

| Variable | Default | Role |
| --- | --- | --- |
| `PORT` | `8003` | Listening port |
| `DATABASE_URL` | required | The login role visibility checks run from: `NOINHERIT`, a member of `anon`, `authenticated` and `service_role` and of nothing else, owning nothing (checked at start-up). A `RESET ROLE` in a project's policy then stops at this role. `baseveo-infra` creates it as `baseveo_authenticator`; the `baseveo-rest` README shows the two statements |
| `OWNER_DATABASE_URL` | required | Postgres database, with `wal_level=logical`; the user must have the `REPLICATION` attribute (`baseveo_realtime`, acting as `baseveo_platform`, in `baseveo-infra`). Auth must let this user itself run `auth.open_credentials`, for the pages of server-rendered applications; without it, only their tokens are refused. Runs the migrations, the change stream and the service's own catalog reads, none of which run project SQL. When it is not the owner of the database, it must be a member of it: the migrations hand `realtime.messages` and the `baseveo_realtime` publication to the database owner, who writes the project's policies and publishes its tables |
| `GATEWAY_SECRET` | required | The service's own secret, which the gateway sends in `X-Baseveo-Gateway-Secret`; at least 32 bytes. Without it, every route except `/healthz` and `/readyz` answers 401 |
| `JWT_PUBLIC_KEYS` | required | Public keys of the access tokens sent in `auth` (hybrid ML-DSA-65 + Ed25519 signature), comma-separated; `auth generate-signing-key` prints them |
| `JWT_ISSUER` | `baseveo-auth` | Expected token issuer |
| `DB_SCHEMA` | `public` | Broadcast schema; internal schemas are refused |
| `STATEMENT_TIMEOUT` | `10s` | Timeout of a visibility check |
| `MAX_SUBSCRIPTIONS` | `100` | Subscriptions and channels per connection |
| `PUBLIC_CHANNELS` | `true` | `false` only accepts private channels |
| `MAX_MESSAGES_PER_SECOND` | `100` | Messages a client sends per second |

## Running

```bash
make build && DATABASE_URL=... OWNER_DATABASE_URL=... JWT_PUBLIC_KEYS=... GATEWAY_SECRET=... ./bin/realtime
```

Liveness probe: `GET /healthz`, which answers `{"service":"realtime","status":"ok","version"}`: the release tag, or `dev` for a local build. Through the gateway: `GET /realtime/v1/healthz` with an API key.

`GET /readyz` says whether the service can serve requests now, where `/healthz` only says that its process runs. It answers 200, or 503 when the database does not answer or the change stream is not connected: `{"service":"realtime","status":"unavailable","version":"v1.2.3","checks":{"database":"ready","replication":"unavailable"}}`. The reason is in the service's log (`not ready`, then `ready again`), never in the answer. The service recovers by itself (the stream reconnects within 30 seconds): restarting it would not help. The checks last 2 seconds at most, and nothing listens before the migrations are applied. In the image, `/realtime healthcheck` asks for it and exits with 1 when the service is not ready.

## Checking

The `e2e` workflow tests the proposed merge on internal pull requests (except Dependabot) and can also run manually. It builds this checkout with the other stack components and runs the [SDK end-to-end suite](https://github.com/Baseveo/baseveo-js#end-to-end-tests-from-source). The job summary lists the exact revisions.

```bash
make check
```

Integration tests, on a throwaway Postgres in logical mode and as a superuser (they create the `realtime_tests_login` login role that visibility checks run from):

```bash
docker run -d --rm --name baseveo-realtime-test-db -e POSTGRES_PASSWORD=test -p 127.0.0.1:55471:5432 postgres:18 -c wal_level=logical
BASEVEO_REALTIME_TEST_DATABASE_URL='postgres://postgres:test@127.0.0.1:55471/postgres?sslmode=disable' make test-integration
docker stop baseveo-realtime-test-db
```

## License

Apache-2.0, see `LICENSE`. The image holds the licenses of its dependencies in `/licenses`. Contributions are signed off with `git commit -s` (DCO), see [CONTRIBUTING.md](https://github.com/Baseveo/.github/blob/main/CONTRIBUTING.md).
