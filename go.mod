module github.com/baseveo/baseveo-realtime

go 1.27.0

require (
	github.com/baseveo/baseveo-go v0.7.0
	github.com/coder/websocket v1.8.15
	github.com/golang-jwt/jwt/v5 v5.4.0
	github.com/jackc/pglogrepl v0.0.0-20261111174325-d50336b09c47
	github.com/jackc/pgx/v5 v5.13.0
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/jackc/pgio v1.0.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/baseveo/baseveo-go => ../baseveo-go
