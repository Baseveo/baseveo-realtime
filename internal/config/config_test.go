package config_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/config"
)

const (
	secret        = "test-secret-of-at-least-thirty-two-bytes"
	gatewaySecret = "a-gateway-secret-of-at-least-32-bytes"
)

func environment(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, found := values[name]
		return value, found
	}
}

func TestLoadAppliesDefaults(t *testing.T) {
	settings, err := config.Load(environment(map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret, "GATEWAY_SECRET": gatewaySecret}))

	require.NoError(t, err)
	assert.Equal(t, config.Config{
		Port:             "8003",
		DatabaseURL:      "postgres://db",
		GatewaySecret:    gatewaySecret,
		Schema:           "public",
		JWTSecret:        []byte(secret),
		JWTIssuer:        "baseveo-auth",
		StatementTimeout: 10 * time.Second,
		MaxSubscriptions: 100,
	}, settings)
}

func TestLoadRefusesUnsafeOrInvalidSettings(t *testing.T) {
	tests := []struct {
		name      string
		values    map[string]string
		wantError string
	}{
		{name: "no database", values: map[string]string{"JWT_SECRET": secret}, wantError: "DATABASE_URL is required"},
		{name: "short secret", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": "short"}, wantError: "JWT_SECRET must be at least 32 bytes"},
		{name: "missing gateway secret", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret}, wantError: "GATEWAY_SECRET must be at least 32 bytes"},
		{name: "short gateway secret", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret, "GATEWAY_SECRET": "short"}, wantError: "GATEWAY_SECRET must be at least 32 bytes"},
		{name: "internal schema", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret, "DB_SCHEMA": "auth"}, wantError: `internal schema "auth"`},
		{name: "bad timeout", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret, "STATEMENT_TIMEOUT": "soon"}, wantError: "STATEMENT_TIMEOUT"},
		{name: "bad subscription limit", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_SECRET": secret, "MAX_SUBSCRIPTIONS": "0"}, wantError: "MAX_SUBSCRIPTIONS"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := config.Load(environment(test.values))

			assert.ErrorContains(t, err, test.wantError)
		})
	}
}
