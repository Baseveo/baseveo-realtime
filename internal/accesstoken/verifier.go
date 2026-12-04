// Package accesstoken verifies the user access tokens issued by baseveo-auth. It applies the same
// checks as the gateway's verifier, and also returns the expiry: a WebSocket outlives its token.
package accesstoken

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Audience is the aud claim baseveo-auth puts in user tokens.
const Audience = "authenticated"

// ErrInvalidToken is returned for any token that is malformed, forged, expired or foreign.
var ErrInvalidToken = errors.New("invalid access token")

// Verifier checks access tokens with the secret shared with baseveo-auth.
type Verifier struct {
	secret []byte
	issuer string
	now    func() time.Time
}

// NewVerifier returns a verifier for tokens issued by issuer. now is time.Now in production.
func NewVerifier(secret []byte, issuer string, now func() time.Time) *Verifier {
	return &Verifier{secret: secret, issuer: issuer, now: now}
}

// Verify checks the token's signature, algorithm, issuer, audience and expiry, and returns the
// user ID and the expiry.
func (verifier *Verifier) Verify(value string) (string, time.Time, error) {
	var claims jwt.RegisteredClaims
	_, err := jwt.ParseWithClaims(value, &claims,
		func(*jwt.Token) (any, error) { return verifier.secret, nil },
		// Pinning the algorithm blocks "alg: none" and algorithm-confusion attacks.
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(verifier.issuer),
		jwt.WithAudience(Audience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(verifier.now),
	)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	if claims.Subject == "" {
		return "", time.Time{}, fmt.Errorf("%w: missing subject", ErrInvalidToken)
	}
	return claims.Subject, claims.ExpiresAt.Time, nil
}
