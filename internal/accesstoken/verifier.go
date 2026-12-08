// Package accesstoken verifies the user access tokens issued by baseveo-auth. It applies the same
// checks as the gateway's verifier, and also returns the expiry: a WebSocket outlives its token.
package accesstoken

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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

// claims are the parts of a user token this service reads. The metadata objects (decision 0018)
// stay raw: policies read them, this service does not.
type claims struct {
	UserMetadata json.RawMessage `json:"user_metadata"`
	AppMetadata  json.RawMessage `json:"app_metadata"`
	jwt.RegisteredClaims
	// all is the whole payload, which policies read through baseveo.jwt() (decision 0023).
	all json.RawMessage
}

// UnmarshalJSON reads the known claims and keeps the whole payload.
func (verified *claims) UnmarshalJSON(payload []byte) error {
	// plain has the fields of claims but not this method, so decoding it does not recurse.
	type plain claims
	var decoded plain
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return err
	}
	*verified = claims(decoded)
	verified.all = slices.Clone(payload)
	return nil
}

// Verify checks the token's algorithm, key, signatures, issuer, audience, expiry and subject,
// and returns the user ID, the expiry, the metadata, which tokens issued before decision 0018 do
// not have, and every claim.
func (verifier *Verifier) Verify(value string) (changes.SignedIn, error) {
	var verified claims
	if err := verifier.verifier.Verify(value, &verified); err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return changes.SignedIn{}, fmt.Errorf("%w: %w: %w", ErrInvalidToken, changes.ErrTokenExpired, err)
		}
		return changes.SignedIn{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	userMetadata, err := compactObject(verified.UserMetadata)
	if err != nil {
		return changes.SignedIn{}, fmt.Errorf("%w: user_metadata: %w", ErrInvalidToken, err)
	}
	appMetadata, err := compactObject(verified.AppMetadata)
	if err != nil {
		return changes.SignedIn{}, fmt.Errorf("%w: app_metadata: %w", ErrInvalidToken, err)
	}
	all, err := compactObject(verified.all)
	if err != nil {
		return changes.SignedIn{}, fmt.Errorf("%w: claims: %w", ErrInvalidToken, err)
	}
	return changes.SignedIn{
		UserID: verified.Subject, ExpiresAt: verified.ExpiresAt.Time, UserMetadata: userMetadata, AppMetadata: appMetadata, Claims: all,
	}, nil
}

// compactObject gives the compact JSON of a metadata claim, or empty when the token has none.
func compactObject(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err != nil {
		return "", err
	}
	return compacted.String(), nil
}
