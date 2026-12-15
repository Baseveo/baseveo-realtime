package config_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	basetoken "github.com/baseveo/baseveo-go/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/config"
)

const gatewaySecret = "a-gateway-secret-of-at-least-32-bytes"

// publicKey is a fixed key, so every test reads the same value.
var publicKey = generatedPublicKey(1)

func generatedPublicKey(seed byte) string {
	key, err := basetoken.GenerateKey(rand.NewChaCha8([32]byte{seed}))
	if err != nil {
		panic(err)
	}
	return key.Public().Encode()
}

func environment(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, found := values[name]
		return value, found
	}
}

func TestLoadAppliesDefaults(t *testing.T) {
	settings, err := config.Load(environment(map[string]string{
		"DATABASE_URL": "postgres://authenticator@db", "OWNER_DATABASE_URL": "postgres://owner@db", "JWT_PUBLIC_KEYS": publicKey, "GATEWAY_SECRET": gatewaySecret,
	}))

	require.NoError(t, err)
	require.Len(t, settings.JWTPublicKeys, 1)
	assert.Equal(t, publicKey, settings.JWTPublicKeys[0].Encode())
	assert.Equal(t, config.Config{
		Port:                 "8003",
		DatabaseURL:          "postgres://authenticator@db",
		OwnerDatabaseURL:     "postgres://owner@db",
		GatewaySecret:        gatewaySecret,
		Schema:               "public",
		JWTPublicKeys:        settings.JWTPublicKeys,
		JWTIssuer:            "baseveo-auth",
		StatementTimeout:     10 * time.Second,
		MaxSubscriptions:     100,
		PublicChannels:       true,
		MaxMessagesPerSecond: 100,
	}, settings)
}

func TestLoadRefusesUnsafeOrInvalidSettings(t *testing.T) {
	tests := []struct {
		name      string
		values    map[string]string
		wantError string
	}{
		{name: "no database", values: map[string]string{"JWT_PUBLIC_KEYS": publicKey}, wantError: "DATABASE_URL is required"},
		{name: "no owner database", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey}, wantError: "OWNER_DATABASE_URL is required"},
		{name: "missing public keys", values: map[string]string{"DATABASE_URL": "postgres://db", "GATEWAY_SECRET": gatewaySecret}, wantError: "JWT_PUBLIC_KEYS: key 1: invalid access token key"},
		{name: "malformed public keys", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": "not-a-key", "GATEWAY_SECRET": gatewaySecret}, wantError: "JWT_PUBLIC_KEYS: key 1: invalid access token key"},
		{name: "missing gateway secret", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey}, wantError: "GATEWAY_SECRET must be at least 32 bytes"},
		{name: "short gateway secret", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "GATEWAY_SECRET": "short"}, wantError: "GATEWAY_SECRET must be at least 32 bytes"},
		{name: "internal schema", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "DB_SCHEMA": "auth"}, wantError: `internal schema "auth"`},
		{name: "bad timeout", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "STATEMENT_TIMEOUT": "soon"}, wantError: "STATEMENT_TIMEOUT"},
		{name: "bad subscription limit", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "MAX_SUBSCRIPTIONS": "0"}, wantError: "MAX_SUBSCRIPTIONS"},
		{name: "bad public channels switch", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "PUBLIC_CHANNELS": "maybe"}, wantError: "PUBLIC_CHANNELS"},
		{name: "bad message rate", values: map[string]string{"DATABASE_URL": "postgres://db", "JWT_PUBLIC_KEYS": publicKey, "MAX_MESSAGES_PER_SECOND": "-1"}, wantError: "MAX_MESSAGES_PER_SECOND"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := config.Load(environment(test.values))

			assert.ErrorContains(t, err, test.wantError)
		})
	}
}
