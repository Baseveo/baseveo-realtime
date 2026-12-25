// Package accesstoken verifies the user access tokens issued by baseveo-auth. It applies the same
// checks as the gateway's verifier, and also returns the expiry: a WebSocket outlives its token.
package accesstoken

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/golang-jwt/jwt/v5"

	basetoken "github.com/baseveo/baseveo-go/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/changes"
)

const (
	// Audience is the aud claim baseveo-auth puts in user tokens.
	Audience = basetoken.Audience
	// RealtimeAudience is the aud claim of the tokens that the page of a server-rendered
	// application gets for this service only. They name the credential that they depend on.
	RealtimeAudience = "baseveo-realtime"
)

// ErrInvalidToken is returned for any token that is malformed, forged, expired or foreign.
var ErrInvalidToken = errors.New("invalid access token")

// Verifier checks access tokens against the public keys of baseveo-auth: this
// service can verify tokens but holds nothing that could forge one.
type Verifier struct {
	keys   map[string]*basetoken.PublicKey
	issuer string
	now    func() time.Time
}

// NewVerifier returns a verifier for tokens issued by issuer and signed with one of keys.
// now is time.Now in production.
func NewVerifier(keys []*basetoken.PublicKey, issuer string, now func() time.Time) (*Verifier, error) {
	// The shared verifier refuses a set of keys that is empty or ambiguous.
	if _, err := basetoken.NewVerifier(keys, issuer, now); err != nil {
		return nil, err
	}
	byID := make(map[string]*basetoken.PublicKey, len(keys))
	for _, key := range keys {
		byID[key.ID()] = key
	}
	return &Verifier{keys: byID, issuer: issuer, now: now}, nil
}

// claims are the parts of a user token this service reads. The metadata objects
// stay raw: policies read them, this service does not.
type claims struct {
	UserMetadata json.RawMessage `json:"user_metadata"`
	AppMetadata  json.RawMessage `json:"app_metadata"`
	CredentialID string          `json:"credential_id"`
	jwt.RegisteredClaims
	// all is the whole payload, which policies read through baseveo.jwt().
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
// and returns the user ID, the expiry, the metadata, which older tokens issued before
// metadata existed do not have, and every claim.
func (verifier *Verifier) Verify(value string) (changes.SignedIn, error) {
	var verified claims
	if err := verifier.parse(value, &verified); err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return changes.SignedIn{}, fmt.Errorf("%w: %w: %w", ErrInvalidToken, changes.ErrTokenExpired, err)
		}
		return changes.SignedIn{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	credentialID := ""
	if !slices.Contains(verified.Audience, Audience) {
		// Without a credential to watch, nothing would end the connection with its session.
		if !credentialPattern.MatchString(verified.CredentialID) {
			return changes.SignedIn{}, fmt.Errorf("%w: realtime token without its credential", ErrInvalidToken)
		}
		credentialID = verified.CredentialID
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
		UserID: verified.Subject, ExpiresAt: verified.ExpiresAt.Time, UserMetadata: userMetadata, AppMetadata: appMetadata, Claims: all, CredentialID: credentialID,
	}, nil
}

// credentialPattern is a UUID as auth writes it.
var credentialPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// parse applies the checks of baseveo-go's Verifier, which only knows the audience of access
// tokens, and accepts the realtime one too. The signature itself is baseveo-go's.
func (verifier *Verifier) parse(value string, verified *claims) error {
	_, err := jwt.ParseWithClaims(value, verified, func(token *jwt.Token) (any, error) {
		id, isString := token.Header["kid"].(string)
		key, found := verifier.keys[id]
		if !isString || !found {
			return nil, errors.New("token names no known key")
		}
		return key, nil
	},
		jwt.WithValidMethods([]string{basetoken.Algorithm}),
		jwt.WithIssuer(verifier.issuer),
		jwt.WithAudience(Audience, RealtimeAudience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(verifier.now),
	)
	if err != nil {
		return err
	}
	if verified.Subject == "" {
		return errors.New("missing subject")
	}
	return nil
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
