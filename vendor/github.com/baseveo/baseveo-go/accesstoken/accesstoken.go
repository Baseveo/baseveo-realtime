// Package accesstoken signs and verifies the access tokens of Baseveo users with a hybrid of
// ML-DSA-65 (post-quantum, FIPS 204) and Ed25519 (decision 0015). A token is valid only when
// both signatures are, so it stays safe as long as either scheme holds.
//
// baseveo-auth signs with a PrivateKey; the services that check tokens hold only PublicKeys, so
// none of them can forge one. Tokens name their key in the kid header, which lets several
// public keys be accepted at once during a rotation.
package accesstoken

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	// Algorithm is the JWS alg of Baseveo tokens. It is private, and will follow the IETF
	// composite signature drafts once they are final.
	Algorithm = "baseveo-ML-DSA-65-Ed25519"
	// Audience is the aud claim of tokens issued to signed-in users.
	Audience = "authenticated"
)

// signatureContext separates Baseveo signatures from any other use of the same keys. Ed25519
// signs in its context mode (Ed25519ctx), so its half is not a valid plain EdDSA signature that
// another library would accept on its own.
const signatureContext = "baseveo access token " + Algorithm

// signatureSize is the ML-DSA-65 signature followed by the Ed25519 one.
const signatureSize = mldsa.MLDSA65SignatureSize + ed25519.SignatureSize

// ErrInvalidToken is returned for any token that is malformed, forged, expired or foreign.
var ErrInvalidToken = errors.New("invalid access token")

var (
	errWrongKeyType   = errors.New("wrong key type for " + Algorithm)
	errSignatureSize  = errors.New("signature has the wrong size")
	errMLDSASignature = errors.New("ML-DSA signature is invalid")
	errEd25519Sig     = errors.New("Ed25519 signature is invalid")
)

// signingMethod plugs the hybrid signature into golang-jwt.
type signingMethod struct{}

func init() {
	// golang-jwt finds the method of a token by its alg header in this registry.
	jwt.RegisterSigningMethod(Algorithm, func() jwt.SigningMethod { return signingMethod{} })
}

func (signingMethod) Alg() string { return Algorithm }

// Sign returns the ML-DSA-65 signature of signingString followed by its Ed25519 signature.
func (signingMethod) Sign(signingString string, key any) ([]byte, error) {
	privateKey, isPrivateKey := key.(*PrivateKey)
	if !isPrivateKey {
		return nil, errWrongKeyType
	}
	message := []byte(signingString)
	mldsaSignature, err := privateKey.mldsa.Sign(nil, message, &mldsa.Options{Context: signatureContext})
	if err != nil {
		return nil, fmt.Errorf("ML-DSA signature: %w", err)
	}
	ed25519Signature, err := privateKey.ed25519.Sign(nil, message, &ed25519.Options{Context: signatureContext})
	if err != nil {
		return nil, fmt.Errorf("Ed25519 signature: %w", err)
	}
	return append(mldsaSignature, ed25519Signature...), nil
}

// Verify accepts the signature only when both of its halves are valid.
func (signingMethod) Verify(signingString string, signature []byte, key any) error {
	publicKey, isPublicKey := key.(*PublicKey)
	if !isPublicKey {
		return errWrongKeyType
	}
	if len(signature) != signatureSize {
		return errSignatureSize
	}
	message := []byte(signingString)
	mldsaSignature := signature[:mldsa.MLDSA65SignatureSize]
	ed25519Signature := signature[mldsa.MLDSA65SignatureSize:]
	if err := mldsa.Verify(publicKey.mldsa, message, mldsaSignature, &mldsa.Options{Context: signatureContext}); err != nil {
		return fmt.Errorf("%w: %w", errMLDSASignature, err)
	}
	if err := ed25519.VerifyWithOptions(publicKey.ed25519, message, ed25519Signature, &ed25519.Options{Context: signatureContext}); err != nil {
		return fmt.Errorf("%w: %w", errEd25519Sig, err)
	}
	return nil
}

// Sign returns claims as a compact token signed with key, whose ID goes in the kid header.
func Sign(claims jwt.Claims, key *PrivateKey) (string, error) {
	token := jwt.NewWithClaims(signingMethod{}, claims)
	token.Header["kid"] = key.id
	value, err := token.SignedString(key)
	if err != nil {
		return "", fmt.Errorf("sign access token: %w", err)
	}
	return value, nil
}

// Verifier checks tokens against a set of public keys.
type Verifier struct {
	keys   map[string]*PublicKey
	issuer string
	now    func() time.Time
}

// NewVerifier returns a verifier for tokens issued by issuer and signed with one of keys, which
// must have distinct IDs. now is time.Now in production.
func NewVerifier(keys []*PublicKey, issuer string, now func() time.Time) (*Verifier, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: no public key", ErrInvalidKey)
	}
	byID := make(map[string]*PublicKey, len(keys))
	for _, key := range keys {
		if _, duplicate := byID[key.id]; duplicate {
			return nil, fmt.Errorf("%w: two public keys have the ID %q", ErrInvalidKey, key.id)
		}
		byID[key.id] = key
	}
	return &Verifier{keys: byID, issuer: issuer, now: now}, nil
}

// Verify checks the token's algorithm, key, both signatures, issuer, audience, expiry and
// subject, and fills claims, which must be a pointer.
func (verifier *Verifier) Verify(value string, claims jwt.Claims) error {
	_, err := jwt.ParseWithClaims(value, claims, verifier.keyFor,
		// Pinning the algorithm blocks "alg: none", HS256 with a guessed secret and
		// algorithm-confusion attacks.
		jwt.WithValidMethods([]string{Algorithm}),
		jwt.WithIssuer(verifier.issuer),
		jwt.WithAudience(Audience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(verifier.now),
	)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	subject, err := claims.GetSubject()
	if err != nil || subject == "" {
		return fmt.Errorf("%w: missing subject", ErrInvalidToken)
	}
	return nil
}

// keyFor picks the public key the token names in its kid header.
func (verifier *Verifier) keyFor(token *jwt.Token) (any, error) {
	id, isString := token.Header["kid"].(string)
	if !isString {
		return nil, errors.New("token names no key")
	}
	key, found := verifier.keys[id]
	if !found {
		return nil, fmt.Errorf("unknown key %q", id)
	}
	return key, nil
}
