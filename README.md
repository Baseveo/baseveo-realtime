# baseforge-realtime

Diffusion temps réel par WebSocket : changements Postgres (réplication logique), broadcast, présence.

Fait partie de Baseforge, une plateforme backend-as-a-service open source. Vue d'ensemble des services : `baseforge-docs/architecture.md`.

## Lancer

```bash
make build && ./bin/realtime
```

Écoute sur le port 8003 par défaut (variable `PORT` pour le changer). Sonde de vie : `GET /healthz`.

## Vérifier

```bash
make check
```

Lance golangci-lint, les tests (avec le détecteur de race) puis la compilation.
