# baseveo-realtime

Changements de lignes Postgres poussés par WebSocket aux clients autorisés à voir ces lignes. Lit la réplication logique (`pgoutput`) et vérifie chaque changement avec le rôle de chaque abonné : les droits et la RLS décident, comme pour l'API REST. Broadcast et présence ne sont pas encore faits.

Fait partie de Baseveo, une plateforme backend-as-a-service open source. Vue d'ensemble des services : `baseveo-docs/architecture.md`.

## Rendre une table temps réel

Seules les tables de la publication `baseveo_realtime` (créée vide au démarrage) sont diffusées, et il leur faut une clé primaire :

```sql
ALTER PUBLICATION baseveo_realtime ADD TABLE public.notes;
-- Facultatif : pour filtrer les suppressions sur une autre colonne que la clé (seulement pour
-- un abonné que la RLS ne limite pas, voir plus bas)
ALTER TABLE public.notes REPLICA IDENTITY FULL;
```

Un abonné reçoit un changement si son rôle a `SELECT` sur la table et, pour un INSERT ou un UPDATE, si la RLS lui laisse lire la ligne. Les politiques voient l'abonné comme l'API REST : `baseveo.user_id()`, `baseveo.role()`, et `baseveo.user_metadata()` et `baseveo.app_metadata()` lus dans son jeton (décision 0018), jusqu'à ce qu'il en envoie un nouveau. Une ligne supprimée ne peut plus être relue : une suppression est envoyée, clé seule, aux rôles qui ont `SELECT` sur la table.

Un filtre sur une suppression compare l'ancienne valeur portée par le flux, que la RLS ne protège pas. Sur une table où la RLS est active, un rôle qui ne la contourne pas (tout sauf `service_role`) ne reçoit donc une suppression filtrée que si le filtre porte sur la clé primaire : sinon, chaque envoi lui dirait si une ligne qu'il ne peut pas lire avait cette valeur. Un abonnement `DELETE` filtré hors de la clé est refusé dans ce cas (`invalid_filter`) ; un abonnement `*` filtré hors de la clé reçoit ses INSERT et UPDATE, mais pas les suppressions.

## Protocole

Connexion par le gateway : `ws://<projet>/realtime/v1/websocket?apikey=<clé>` (les navigateurs ne peuvent pas mettre d'en-tête sur la poignée de main). Messages JSON texte, 64 Kio au plus.

Client vers serveur :

```json
{"type": "auth", "access_token": "<JWT utilisateur, ou \"\" pour se déconnecter>"}
{"type": "subscribe", "id": "1", "table": "notes", "event": "*", "filter": "owner=eq.42"}
{"type": "unsubscribe", "id": "1"}
{"type": "ping", "ref": "7"}
```

`event` vaut `*` (défaut), `INSERT`, `UPDATE` ou `DELETE`. `filter` n'accepte que `colonne=eq.valeur`, comparé selon le type de la colonne. 100 abonnements au plus par connexion, `id` de 1 à 64 caractères.

Serveur vers client : `subscribed`, `unsubscribed`, `authenticated {role, expires_at}`, `pong {ref}`, `error {id?, code, reason?, message, parameter?, position?, expected?}` (voir « Erreurs ») et

```json
{"type": "change", "id": "1", "table": "notes", "event": "UPDATE",
 "record": {"id": 1, "title": "..."}, "old_record": null, "commit_timestamp": "2026-12-04T10:00:00.123Z"}
```

- `record` est la ligne telle que l'abonné la lit au moment de l'envoi, `null` pour une suppression. Si une transaction suivante l'a déjà supprimée, le changement n'est pas envoyé.
- `old_record` ne contient que l'ancienne clé primaire, quand le changement l'a supprimée ou modifiée.
- Un client trop lent (256 messages en attente) est déconnecté avec le code 1013.

### Erreurs

Format de la décision 0016, avec une différence : dans un message `error` du WebSocket, le cas large est dans `code` (le protocole l'avait avant la décision), pas dans `error`. Champs facultatifs, présents seulement s'ils ont une valeur : `reason` (cas précis), `parameter` (champ du message en cause), `position` (caractère du message où la lecture JSON a échoué, à partir de 1) et `expected` (valeurs acceptées). Un champ inconnu dans un message est refusé.

| `code` | `reason` |
| --- | --- |
| `invalid_message` | `invalid_json`, `unknown_type`, `unknown_field`, `invalid_field_type`, `invalid_id`, `invalid_event`, `missing_table` |
| `not_found` | `unknown_table`, `unknown_subscription` |
| `table_not_published`, `no_primary_key` | seulement pour un rôle qui a `SELECT` : les autres reçoivent `permission_denied` |
| `invalid_filter` | `invalid_filter_syntax`, `unsupported_operator`, `unknown_column` (colonnes de la table dans `expected`, seulement pour un rôle qui a `SELECT`), `delete_filter_outside_key` (clé primaire dans `expected`) |
| `permission_denied` | `insufficient_privilege` |
| `duplicate_id`, `too_many_subscriptions` | |
| `invalid_token` | `invalid_token`, `token_expired` (rafraîchir la session et renvoyer un `auth`) ; dans les deux cas la connexion repasse au rôle de la clé API |
| `token_expired` | jeton expiré pendant la connexion : la connexion repasse au rôle de la clé API ; renvoyer un `auth` |
| `changes_missed` | flux interrompu : relire les données |

La poignée de main répond en JSON au format HTTP de la décision 0016 : `unauthorized` / `missing_identity` (401), `invalid_token` / `token_expired` (401), `upgrade_required` / `not_a_websocket` ou `unsupported_websocket_version` (426, seule la version 13 est acceptée), `invalid_handshake` / `missing_websocket_key` (400), `not_found` / `unknown_route` (404) et `method_not_allowed` (405, avec `Allow`).

## Configuration

| Variable | Défaut | Rôle |
| --- | --- | --- |
| `PORT` | `8003` | Port d'écoute |
| `DATABASE_URL` | requis | Base Postgres, avec `wal_level=logical` ; l'utilisateur doit avoir l'attribut `REPLICATION` |
| `GATEWAY_SECRET` | requis | Secret propre au service, que le gateway envoie dans `X-Baseveo-Gateway-Secret` ; 32 octets au moins. Sans lui, toute route sauf `/healthz` répond 401 |
| `JWT_PUBLIC_KEYS` | requis | Clés publiques des access tokens envoyés dans `auth` (signature hybride ML-DSA-65 + Ed25519, décision 0015), séparées par des virgules ; `auth generate-signing-key` les affiche |
| `JWT_ISSUER` | `baseveo-auth` | Émetteur attendu des jetons |
| `DB_SCHEMA` | `public` | Schéma diffusé ; les schémas internes sont refusés |
| `STATEMENT_TIMEOUT` | `10s` | Délai d'une vérification de visibilité |
| `MAX_SUBSCRIPTIONS` | `100` | Abonnements par connexion |

## Lancer

```bash
make build && DATABASE_URL=... JWT_PUBLIC_KEYS=... GATEWAY_SECRET=... ./bin/realtime
```

Sonde de vie : `GET /healthz`.

## Vérifier

```bash
make check
```

Tests d'intégration, sur un Postgres jetable en logique et en superutilisateur :

```bash
docker run -d --rm --name baseveo-realtime-test-db -e POSTGRES_PASSWORD=test -p 127.0.0.1:55471:5432 postgres:18 -c wal_level=logical
BASEVEO_REALTIME_TEST_DATABASE_URL='postgres://postgres:test@127.0.0.1:55471/postgres?sslmode=disable' make test-integration
docker stop baseveo-realtime-test-db
```

## Licence

Apache-2.0, voir `LICENSE`. Contributions signées avec `git commit -s` (DCO), voir `baseveo-docs/CONTRIBUTING.md`.
