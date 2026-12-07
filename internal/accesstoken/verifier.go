// Package accesstoken verifies the user access tokens issued by baseveo-auth. It applies the same
// checks as the gateway's verifier, and also returns the expiry: a WebSocket outlives its token.
package accesstoken

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"

	basetoken "github.com/baseveo/baseveo-go/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/changes"
)

// Audience is the aud claim baseveo-auth puts in user tokens.
const Audience = basetoken.Audience

// ErrInvalidToken is returned for any token that is malformed, forged, expired or foreign.
var ErrInvalidToken = errors.New("invalid access token")

// Verifier checks access tokens against the public keys of baseveo-auth (decision 0015): this
// service can verify tokens but holds nothing that could forge one.
type Verifier struct {
	verifier *basetoken.Verifier
}

// NewVerifier returns a verifier for tokens issued by issuer and signed with one of keys.
// now is time.Now in production.
func NewVerifier(keys []*basetoken.PublicKey, issuer string, now func() time.Time) (*Verifier, error) {
	verifier, err := basetoken.NewVerifier(keys, issuer, now)
	if err != nil {
		return nil, err
	}
	return &Verifier{verifier: verifier}, nil
}

// Verify checks the token's algorithm, key, signatures, issuer, audience, expiry and subject,
// and returns the user ID and the expiry.
func (verifier *Verifier) Verify(value string) (string, time.Time, error) {
	var claims jwt.RegisteredClaims
	if err := verifier.verifier.Verify(value, &claims); err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return "", time.Time{}, fmt.Errorf("%w: %w: %w", ErrInvalidToken, changes.ErrTokenExpired, err)
		}
		return "", time.Time{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	return claims.Subject, claims.ExpiresAt.Time, nil
}
