# baseveo-realtime

Service Go de Baseveo : changements de lignes Postgres poussés par WebSocket aux abonnés autorisés. Protocole et configuration dans `README.md`.

## Commandes

- `make test` : tests unitaires (`go test -race ./...`), sans base ni réseau
- `make test-integration` : catalogue et flux de réplication sur un vrai Postgres (`BASEVEO_REALTIME_TEST_DATABASE_URL`, base jetable avec `wal_level=logical`, en superutilisateur)
- `make lint` : golangci-lint v2 ; `golangci-lint run --build-tags integration ./...` pour inclure les tests d'intégration
- `make check` : lint, tests unitaires et compilation, à lancer avant de rendre une modification
- CI (`.github/workflows/check.yml`, à chaque push sur `main` et pull request) : lint, `make test build`, puis `make test-integration` sur un Postgres 18 jetable (`wal_level=logical`)
- Release (`.github/workflows/release.yml`, à chaque tag `v*.*.*`) : image amd64 et arm64 poussée sur `ghcr.io/baseveo/baseveo-realtime`, voir `baseveo-docs/releasing.md`

## Structure

- `internal/changes` : domaine. `Session` (une connexion : identité, abonnements, file d'envoi, erreurs détaillées de la décision 0016), `Hub` (distribue un changement aux sessions qui peuvent le voir), interfaces `Catalog` et `TokenVerifier`
- `internal/postgres` : `Stream` (réplication logique, slot temporaire, reconnexion), `decoder` (messages pgoutput vers `changes.Change`, retenus jusqu'au commit), `Catalog` (catalogue, droits, relecture de la ligne avec le rôle de l'abonné via `callerrole`), migration de la publication
- `internal/socket` : poignée de main WebSocket, identité transmise par le gateway, boucles de lecture et d'écriture
- `internal/accesstoken` : vérification des access tokens par les clés publiques (paquet `accesstoken` de baseveo-go), mêmes règles que le gateway, avec l'expiration en plus
- `internal/config` : variables d'environnement

## Règles de sécurité à ne pas casser

- Un INSERT ou un UPDATE n'est envoyé qu'après relecture de la ligne avec le rôle de l'abonné (`callerrole.Run`) : jamais à partir des valeurs du flux, qui ignorent la RLS. Un refus de Postgres vaut « invisible ».
- Une suppression ne porte que la clé primaire, et seulement aux rôles qui ont `SELECT` sur la table. `old_record` ne contient jamais que la clé.
- Un filtre de suppression hors de la clé primaire ne s'applique qu'à un rôle que la RLS ne limite pas sur la table (`Catalog.SeesAllRows`) : pour les autres, il servirait d'oracle sur les anciennes valeurs de lignes cachées.
- Un jeton refusé ou expiré fait repasser la connexion au rôle de la clé API, jamais l'inverse.
- Les schémas internes (`auth`, `storage`, `realtime`, `baseveo`…) ne sont jamais diffusés : le décodeur ignore tout ce qui n'est pas dans `DB_SCHEMA`.
- Un client lent est déconnecté plutôt que de ralentir les autres.
- Les colonnes d'une table ne sont listées dans une erreur (`unknown_column`) qu'après la vérification de `SELECT` : un rôle sans droit de lecture n'apprend pas le schéma de la table.

## Conventions

- Imports groupés stdlib, externes, puis `github.com/baseveo`.
- Tests table-driven avec testify, Arrange-Act-Assert ; les tests unitaires du domaine utilisent les faux de `internal/changes/fakes_test.go`.
- Une nouvelle migration est un nouveau fichier `NNNN_nom.sql` ; ne jamais modifier une migration déjà livrée.
- `github.com/baseveo/baseveo-go` (migrations, `callerrole`) est vendorisé dans `vendor/` : après un nouveau tag, `go get github.com/baseveo/baseveo-go@<tag> && go mod tidy && go mod vendor`.
- Toutes les routes sauf `GET /healthz` s'enregistrent sur le mux `api`, enveloppé par `gatewayauth` (baseveo-go) : rien d'autre sur le mux racine, sinon la route accepte des en-têtes d'identité de n'importe qui.
- `internal/accesstoken` est une copie adaptée de celui du gateway : à extraire dans baseveo-go à la troisième copie.
