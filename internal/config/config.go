// Package config reads the realtime service settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	basetoken "github.com/baseveo/baseveo-go/accesstoken"
	"github.com/baseveo/baseveo-go/gatewayauth"
)

// internalSchemas hold Baseveo's own data and must never be streamed to clients.
var internalSchemas = []string{"auth", "rest", "storage", "realtime", "baseveo", "pg_catalog", "information_schema"}

// Config holds the realtime service settings.
type Config struct {
	Port        string
	DatabaseURL string
	// GatewaySecret is what the gateway sends to show that a request comes from it.
	GatewaySecret string
	Schema        string
	// JWTPublicKeys verify user access tokens; several are listed during a key rotation.
	JWTPublicKeys    []*basetoken.PublicKey
	JWTIssuer        string
	StatementTimeout time.Duration
	MaxSubscriptions int
	// PublicChannels lets clients join channels that are not private (decision 0020).
	PublicChannels       bool
	MaxMessagesPerSecond int
}

// Load reads the settings through lookup (os.LookupEnv in production) and reports every problem at once.
func Load(lookup func(string) (string, bool)) (Config, error) {
	var problems []error

	settings := Config{
		Port:          valueOr(lookup, "PORT", "8003"),
		DatabaseURL:   valueOr(lookup, "DATABASE_URL", ""),
		GatewaySecret: valueOr(lookup, "GATEWAY_SECRET", ""),
		Schema:        valueOr(lookup, "DB_SCHEMA", "public"),
		JWTIssuer:     valueOr(lookup, "JWT_ISSUER", "baseveo-auth"),
	}
	if settings.DatabaseURL == "" {
		problems = append(problems, errors.New("DATABASE_URL is required"))
	}
	if len(settings.GatewaySecret) < gatewayauth.MinimumSecretBytes {
		problems = append(problems, fmt.Errorf("GATEWAY_SECRET must be at least %d bytes", gatewayauth.MinimumSecretBytes))
	}
	if slices.Contains(internalSchemas, settings.Schema) {
		problems = append(problems, fmt.Errorf("DB_SCHEMA must not be the internal schema %q", settings.Schema))
	}
	publicKeys, err := basetoken.ParsePublicKeys(valueOr(lookup, "JWT_PUBLIC_KEYS", ""))
	if err != nil {
		problems = append(problems, fmt.Errorf("JWT_PUBLIC_KEYS: %w (printed by: auth generate-signing-key)", err))
	}
	settings.JWTPublicKeys = publicKeys

	statementTimeout, err := time.ParseDuration(valueOr(lookup, "STATEMENT_TIMEOUT", "10s"))
	if err != nil || statementTimeout < time.Millisecond {
		problems = append(problems, errors.New("STATEMENT_TIMEOUT must be a duration of at least 1ms, such as 10s"))
	}
	settings.StatementTimeout = statementTimeout

	maxSubscriptions, err := strconv.Atoi(valueOr(lookup, "MAX_SUBSCRIPTIONS", "100"))
	if err != nil || maxSubscriptions <= 0 {
		problems = append(problems, errors.New("MAX_SUBSCRIPTIONS must be a positive integer"))
	}
	settings.MaxSubscriptions = maxSubscriptions

	publicChannels, err := strconv.ParseBool(valueOr(lookup, "PUBLIC_CHANNELS", "true"))
	if err != nil {
		problems = append(problems, errors.New("PUBLIC_CHANNELS must be true or false"))
	}
	settings.PublicChannels = publicChannels

	maxMessages, err := strconv.Atoi(valueOr(lookup, "MAX_MESSAGES_PER_SECOND", "100"))
	if err != nil || maxMessages <= 0 {
		problems = append(problems, errors.New("MAX_MESSAGES_PER_SECOND must be a positive integer"))
	}
	settings.MaxMessagesPerSecond = maxMessages

	if len(problems) > 0 {
		return Config{}, errors.Join(problems...)
	}
	return settings, nil
}

func valueOr(lookup func(string) (string, bool), name, fallback string) string {
	if value, found := lookup(name); found && value != "" {
		return value
	}
	return fallback
}
