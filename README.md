# baseveo-realtime

Changements de lignes Postgres poussés par WebSocket aux clients autorisés à voir ces lignes. Lit la réplication logique (`pgoutput`) et vérifie chaque changement avec le rôle de chaque abonné : les droits et la RLS décident, comme pour l'API REST. Relaie aussi les messages entre clients d'un même canal (broadcast) et l'état des clients connectés (présence), dans des canaux publics ou privés dont l'accès se décide par des politiques RLS (décision 0020).

Fait partie de Baseveo, une plateforme backend-as-a-service open source. Vue d'ensemble des services : `baseveo-docs/architecture.md`.

## Rendre une table temps réel

Seules les tables de la publication `baseveo_realtime` (créée vide au démarrage) sont diffusées, et il leur faut une clé primaire :

```sql
ALTER PUBLICATION baseveo_realtime ADD TABLE public.notes;
-- Facultatif : pour filtrer les suppressions sur une autre colonne que la clé (seulement pour
-- un abonné que la RLS ne limite pas, voir plus bas)
ALTER TABLE public.notes REPLICA IDENTITY FULL;
```

Un abonné reçoit un changement si son rôle a `SELECT` sur la table et, pour un INSERT ou un UPDATE, si la RLS lui laisse lire la ligne. Les politiques voient l'abonné comme l'API REST : `baseveo.user_id()`, `baseveo.role()`, et `baseveo.user_metadata()`, `baseveo.app_metadata()`, `baseveo.jwt()`, `baseveo.aal()` et `baseveo.is_anonymous()` lus dans son jeton (décisions 0018 et 0023), jusqu'à ce qu'il en envoie un nouveau. Une ligne supprimée ne peut plus être relue : une suppression est envoyée, clé seule, aux rôles qui ont `SELECT` sur la table.

Un filtre sur une suppression compare l'ancienne valeur portée par le flux, que la RLS ne protège pas. Sur une table où la RLS est active, un rôle qui ne la contourne pas (tout sauf `service_role`) ne reçoit donc une suppression filtrée que si le filtre porte sur la clé primaire : sinon, chaque envoi lui dirait si une ligne qu'il ne peut pas lire avait cette valeur. Un abonnement `DELETE` filtré hors de la clé est refusé dans ce cas (`invalid_filter`) ; un abonnement `*` filtré hors de la clé reçoit ses INSERT et UPDATE, mais pas les suppressions.

## Canaux privés

Un canal rejoint avec `"private": true` n'est ouvert qu'aux clients que les politiques RLS de `realtime.messages` laissent passer. La politique `SELECT` donne le droit de recevoir, la politique `INSERT` (`WITH CHECK`) celui d'envoyer, pour chaque `extension` : `broadcast` ou `presence`. Sans politique, un canal privé est fermé à `anon` et `authenticated` ; `service_role` entre partout.

```sql
-- Chaque utilisateur reçoit et envoie dans son propre salon, et y partage sa présence.
CREATE POLICY "own room: receive" ON realtime.messages FOR SELECT TO authenticated
    USING (topic = 'room:' || baseveo.user_id());
CREATE POLICY "own room: send" ON realtime.messages FOR INSERT TO authenticated
    WITH CHECK (topic = 'room:' || baseveo.user_id());
```

Les droits sont lus à l'entrée dans le canal et relus à chaque changement d'identité (`auth`, jeton expiré) : un canal qui n'est plus lisible est fermé (`channel_access_revoked`). Un droit retiré en base sans changement d'identité s'applique au prochain `join`. La table reste vide : le service y insère des lignes d'essai dans une transaction qu'il annule.

## Protocole

Connexion par le gateway : `ws://<projet>/realtime/v1/websocket?apikey=<clé>` (les navigateurs ne peuvent pas mettre d'en-tête sur la poignée de main). Messages JSON texte, 64 Kio au plus.

Client vers serveur :

```json
{"type": "auth", "access_token": "<JWT utilisateur, ou \"\" pour se déconnecter>"}
{"type": "subscribe", "id": "1", "table": "notes", "event": "*", "filter": "owner=eq.42"}
{"type": "unsubscribe", "id": "1"}
{"type": "join", "id": "2", "topic": "room:42", "private": false, "self": false, "presence_key": "alice"}
{"type": "broadcast", "id": "2", "event": "typing", "payload": {"user": "alice"}, "ref": "8"}
{"type": "track", "id": "2", "payload": {"status": "online"}, "ref": "9"}
{"type": "untrack", "id": "2"}
{"type": "leave", "id": "2"}
{"type": "ping", "ref": "7"}
```

Abonnement : `event` vaut `*` (défaut), `INSERT`, `UPDATE` ou `DELETE`. `filter` n'accepte que `colonne=eq.valeur`, comparé selon le type de la colonne.

Canal : `topic` de 1 à 255 octets ; un canal public et un canal privé du même `topic` sont distincts. `self` renvoie à l'expéditeur ses propres broadcasts. `presence_key` (facultatif, tiré au hasard sinon) regroupe les présences d'un même client sur plusieurs connexions. `payload` est un objet JSON, `{}` par défaut ; une présence fait 4 Kio au plus. Un `broadcast`, `track` ou `untrack` qui porte un `ref` reçoit `ack {id, ref}` ; une erreur sur un message de canal reprend aussi son `ref`.

Abonnements et canaux partagent les `id` (1 à 64 caractères) et la limite de 100 par connexion. Un client envoie 100 messages par seconde au plus ; au-delà, le message est perdu et le serveur répond `rate_limited`.

Serveur vers client : `subscribed`, `unsubscribed`, `joined {id, presence_key}`, `left`, `ack {id, ref}`, `authenticated {role, expires_at}`, `pong {ref}`, `error {id?, code, reason?, message, parameter?, position?, expected?}` (voir « Erreurs »), et

```json
{"type": "broadcast", "id": "2", "event": "typing", "payload": {"user": "alice"}}
{"type": "presence_state", "id": "2", "state": {"alice": [{"presence_ref": "…", "payload": {"status": "online"}}]}}
{"type": "presence_diff", "id": "2", "joins": {"bob": [{"presence_ref": "…", "payload": {}}]}, "leaves": {}}
```

`presence_state` arrive après `joined` et après tout gain du droit de voir la présence ; `presence_diff` donne ensuite chaque arrivée et départ. Un `track` qui remplace une présence l'annonce dans `leaves` et la nouvelle dans `joins`. Pour les changements de lignes :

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
| `invalid_message` | `invalid_json`, `unknown_type`, `unknown_field`, `invalid_field_type`, `invalid_id`, `invalid_event`, `missing_table`, `invalid_topic`, `invalid_presence_key`, `invalid_payload`, `payload_too_large` |
| `not_found` | `unknown_table`, `unknown_subscription`, `unknown_channel` |
| `table_not_published`, `no_primary_key` | seulement pour un rôle qui a `SELECT` : les autres reçoivent `permission_denied` |
| `invalid_filter` | `invalid_filter_syntax`, `unsupported_operator`, `unknown_column` (colonnes de la table dans `expected`, seulement pour un rôle qui a `SELECT`), `delete_filter_outside_key` (clé primaire dans `expected`) |
| `permission_denied` | `insufficient_privilege`, `public_channels_disabled`, `channel_access_denied`, `channel_access_revoked` (le canal est fermé), `broadcast_not_allowed`, `presence_not_allowed` |
| `duplicate_id`, `too_many_subscriptions`, `rate_limited` | |
| `internal_error` | sur un canal privé : politiques illisibles ; le canal n'est pas ouvert, ou fermé s'il l'était |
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
| `MAX_SUBSCRIPTIONS` | `100` | Abonnements et canaux par connexion |
| `PUBLIC_CHANNELS` | `true` | `false` n'accepte que les canaux privés |
| `MAX_MESSAGES_PER_SECOND` | `100` | Messages qu'un client envoie par seconde |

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
