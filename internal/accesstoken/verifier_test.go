package accesstoken_test

import (
	"errors"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	basetoken "github.com/baseveo/baseveo-go/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/changes"
)

const issuer = "baseveo-auth"

var now = time.Date(2026, time.December, 4, 10, 0, 0, 0, time.UTC)

// signingKey derives a key from seed, so tests get the same key every run.
func signingKey(t *testing.T, seed byte) *basetoken.PrivateKey {
	t.Helper()
	key, err := basetoken.GenerateKey(rand.NewChaCha8([32]byte{seed}))
	require.NoError(t, err)
	return key
}

func validClaims() jwt.MapClaims {
	return jwt.MapClaims{
		"sub": "user-1", "role": "authenticated",
		"iss": issuer, "aud": accesstoken.Audience, "exp": now.Add(time.Hour).Unix(),
	}
}

func sign(t *testing.T, claims jwt.MapClaims, key *basetoken.PrivateKey) string {
	t.Helper()
	token, err := basetoken.Sign(claims, key)
	require.NoError(t, err)
	return token
}

func newVerifier(t *testing.T, keys ...*basetoken.PrivateKey) *accesstoken.Verifier {
	t.Helper()
	publicKeys := make([]*basetoken.PublicKey, 0, len(keys))
	for _, key := range keys {
		publicKeys = append(publicKeys, key.Public())
	}
	verifier, err := accesstoken.NewVerifier(publicKeys, issuer, func() time.Time { return now })
	require.NoError(t, err)
	return verifier
}

func TestVerifyReturnsTheUserAndExpiryOfAValidToken(t *testing.T) {
	key := signingKey(t, 1)
	token := sign(t, validClaims(), key)

	user, err := newVerifier(t, key).Verify(token)

	require.NoError(t, err)
	assert.Equal(t, "user-1", user.UserID)
	assert.Equal(t, now.Add(time.Hour), user.ExpiresAt.UTC())
	assert.Empty(t, user.UserMetadata)
	assert.Empty(t, user.AppMetadata)
}

func TestVerifyReturnsTheMetadataOfTheToken(t *testing.T) {
	key := signingKey(t, 1)
	claims := validClaims()
	claims["user_metadata"] = map[string]any{"name": "Alice"}
	claims["app_metadata"] = map[string]any{"plan": "pro"}

	user, err := newVerifier(t, key).Verify(sign(t, claims, key))

	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"Alice"}`, user.UserMetadata)
	assert.JSONEq(t, `{"plan":"pro"}`, user.AppMetadata)
}

func TestVerifyReturnsEveryClaimOfTheToken(t *testing.T) {
	key := signingKey(t, 1)
	claims := validClaims()
	claims["aal"] = "aal2"
	claims["is_anonymous"] = false

	user, err := newVerifier(t, key).Verify(sign(t, claims, key))

	require.NoError(t, err)
	assert.JSONEq(t, `{
		"sub": "user-1", "role": "authenticated", "iss": "baseveo-auth", "aud": "`+accesstoken.Audience+`",
		"exp": `+strconv.FormatInt(now.Add(time.Hour).Unix(), 10)+`, "aal": "aal2", "is_anonymous": false
	}`, user.Claims)
}

func TestVerifyAcceptsATokenSignedWithAnyListedKey(t *testing.T) {
	previousKey := signingKey(t, 1)
	token := sign(t, validClaims(), previousKey)

	_, err := newVerifier(t, signingKey(t, 2), previousKey).Verify(token)

	require.NoError(t, err)
}

func TestVerifyRejectsTokensWithWrongClaims(t *testing.T) {
	tests := []struct {
		name  string
		claim string
		value any
	}{
		{name: "other issuer", claim: "iss", value: "someone-else"},
		{name: "other audience", claim: "aud", value: "service"},
		{name: "expired", claim: "exp", value: now.Unix()},
		{name: "no subject", claim: "sub", value: ""},
	}
	key := signingKey(t, 1)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claims := validClaims()
			claims[test.claim] = test.value

			_, err := newVerifier(t, key).Verify(sign(t, claims, key))

			require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
		})
	}
}

func TestVerifySaysWhenAGenuineTokenExpired(t *testing.T) {
	tests := []struct {
		name          string
		signedBy      byte
		expectExpired bool
	}{
		{name: "genuine", signedBy: 1, expectExpired: true},
		{name: "forged", signedBy: 2, expectExpired: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claims := validClaims()
			claims["exp"] = now.Add(-time.Second).Unix()

			_, err := newVerifier(t, signingKey(t, 1)).Verify(sign(t, claims, signingKey(t, test.signedBy)))

			require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
			assert.Equal(t, test.expectExpired, errors.Is(err, changes.ErrTokenExpired))
		})
	}
}

func TestVerifyRejectsTokensWithoutExpiry(t *testing.T) {
	key := signingKey(t, 1)
	claims := validClaims()
	delete(claims, "exp")

	_, err := newVerifier(t, key).Verify(sign(t, claims, key))

	require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
}

func TestVerifyRejectsTokensSignedWithAnUnlistedKey(t *testing.T) {
	token := sign(t, validClaims(), signingKey(t, 2))

	_, err := newVerifier(t, signingKey(t, 1)).Verify(token)

	require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
}

// Tokens of the shared-secret era must stop working the moment the hybrid signature ships.
func TestVerifyRejectsHS256Tokens(t *testing.T) {
	legacy, err := jwt.NewWithClaims(jwt.SigningMethodHS256, validClaims()).SignedString([]byte("test-secret-of-at-least-thirty-two-bytes"))
	require.NoError(t, err)

	_, err = newVerifier(t, signingKey(t, 1)).Verify(legacy)

	require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
}

func TestVerifyRejectsUnsignedTokens(t *testing.T) {
	unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, validClaims()).SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)

	_, err = newVerifier(t, signingKey(t, 1)).Verify(unsigned)

	require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
}

const pageID = "0199f3c0-8f0a-7c3e-9d5b-3a1f0c2b4d6e"

func realtimeClaims() jwt.MapClaims {
	claims := validClaims()
	claims["aud"] = accesstoken.RealtimeAudience
	claims["credential_id"] = pageID
	return claims
}

func TestVerifyReturnsTheCredentialOfARealtimeToken(t *testing.T) {
	key := signingKey(t, 1)

	user, err := newVerifier(t, key).Verify(sign(t, realtimeClaims(), key))

	require.NoError(t, err)
	assert.Equal(t, "user-1", user.UserID)
	assert.Equal(t, pageID, user.CredentialID)
}

func TestVerifyRejectsARealtimeTokenThatNothingCouldEnd(t *testing.T) {
	key := signingKey(t, 1)
	for name, value := range map[string]any{"none": nil, "empty": "", "not a UUID": "credential", "capitals": "0199F3C0-8F0A-7C3E-9D5B-3A1F0C2B4D6E"} {
		t.Run(name, func(t *testing.T) {
			claims := realtimeClaims()
			claims["credential_id"] = value

			_, err := newVerifier(t, key).Verify(sign(t, claims, key))

			require.ErrorIs(t, err, accesstoken.ErrInvalidToken)
		})
	}
}

func TestNewVerifierNeedsDistinctKeys(t *testing.T) {
	key := signingKey(t, 1).Public()
	for name, keys := range map[string][]*basetoken.PublicKey{"none": nil, "twice the same": {key, key}} {
		t.Run(name, func(t *testing.T) {
			_, err := accesstoken.NewVerifier(keys, issuer, time.Now)

			assert.Error(t, err)
		})
	}
}
