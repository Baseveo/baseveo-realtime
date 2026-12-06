package accesstoken

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// ErrInvalidKey reports a key or key list that cannot be used.
var ErrInvalidKey = errors.New("invalid access token key")

// keyIDBytes is the random part of a generated key ID, enough to tell keys apart during a rotation.
const keyIDBytes = 8

// keyIDPattern keeps IDs free of the separators of the text encoding ('.' and ',').
var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Sizes of the encoded key material. ML-DSA comes first, as in the IETF composite drafts.
const (
	privateMaterialSize = mldsa.PrivateKeySize + ed25519.SeedSize
	publicMaterialSize  = mldsa.MLDSA65PublicKeySize + ed25519.PublicKeySize
)

// PrivateKey signs access tokens. Only baseveo-auth holds it.
type PrivateKey struct {
	id      string
	mldsa   *mldsa.PrivateKey
	ed25519 ed25519.PrivateKey
	public  *PublicKey
}

// PublicKey verifies access tokens. Every service that checks tokens holds the public keys.
type PublicKey struct {
	id      string
	mldsa   *mldsa.PublicKey
	ed25519 ed25519.PublicKey
}

// GenerateKey returns a new key drawn from random, which must be crypto/rand.Reader in production.
func GenerateKey(random io.Reader) (*PrivateKey, error) {
	material := make([]byte, keyIDBytes+privateMaterialSize)
	if _, err := io.ReadFull(random, material); err != nil {
		return nil, fmt.Errorf("generate access token key: %w", err)
	}
	return newPrivateKey(hex.EncodeToString(material[:keyIDBytes]), material[keyIDBytes:])
}

// ParsePrivateKey reads a key written by Encode.
func ParsePrivateKey(encoded string) (*PrivateKey, error) {
	id, material, err := splitEncoded(encoded, privateMaterialSize)
	if err != nil {
		return nil, err
	}
	return newPrivateKey(id, material)
}

func newPrivateKey(id string, material []byte) (*PrivateKey, error) {
	mldsaKey, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), material[:mldsa.PrivateKeySize])
	if err != nil {
		return nil, fmt.Errorf("%w: ML-DSA seed: %w", ErrInvalidKey, err)
	}
	ed25519Key := ed25519.NewKeyFromSeed(material[mldsa.PrivateKeySize:])
	mldsaPublic, isMLDSA := mldsaKey.Public().(*mldsa.PublicKey)
	ed25519Public, isEd25519 := ed25519Key.Public().(ed25519.PublicKey)
	if !isMLDSA || !isEd25519 {
		return nil, fmt.Errorf("%w: unexpected public key types", ErrInvalidKey)
	}
	return &PrivateKey{
		id:      id,
		mldsa:   mldsaKey,
		ed25519: ed25519Key,
		public:  &PublicKey{id: id, mldsa: mldsaPublic, ed25519: ed25519Public},
	}, nil
}

// ID names the key in the kid header of the tokens it signs.
func (key *PrivateKey) ID() string { return key.id }

// Public returns the key that verifies this key's tokens.
func (key *PrivateKey) Public() *PublicKey { return key.public }

// Encode returns the key as text for an environment variable: its ID, a dot, then both seeds
// in base64url. The result is a secret.
func (key *PrivateKey) Encode() string {
	material := make([]byte, 0, privateMaterialSize)
	material = append(material, key.mldsa.Bytes()...)
	material = append(material, key.ed25519.Seed()...)
	return key.id + "." + base64.RawURLEncoding.EncodeToString(material)
}

// String names the key without its secret, so that logging it by mistake leaks nothing.
func (key *PrivateKey) String() string { return "accesstoken.PrivateKey(" + key.id + ")" }

// ParsePublicKey reads a key written by Encode.
func ParsePublicKey(encoded string) (*PublicKey, error) {
	id, material, err := splitEncoded(encoded, publicMaterialSize)
	if err != nil {
		return nil, err
	}
	mldsaKey, err := mldsa.NewPublicKey(mldsa.MLDSA65(), material[:mldsa.MLDSA65PublicKeySize])
	if err != nil {
		return nil, fmt.Errorf("%w: ML-DSA public key: %w", ErrInvalidKey, err)
	}
	return &PublicKey{id: id, mldsa: mldsaKey, ed25519: ed25519.PublicKey(material[mldsa.MLDSA65PublicKeySize:])}, nil
}

// ParsePublicKeys reads a comma-separated list of keys written by Encode, as during a rotation.
func ParsePublicKeys(encoded string) ([]*PublicKey, error) {
	entries := strings.Split(encoded, ",")
	keys := make([]*PublicKey, 0, len(entries))
	for index, entry := range entries {
		key, err := ParsePublicKey(strings.TrimSpace(entry))
		if err != nil {
			return nil, fmt.Errorf("key %d: %w", index+1, err)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// ID names the key, as in the kid header of the tokens it verifies.
func (key *PublicKey) ID() string { return key.id }

// Encode returns the key as text: its ID, a dot, then both public keys in base64url.
func (key *PublicKey) Encode() string {
	return key.id + "." + base64.RawURLEncoding.EncodeToString(key.material())
}

func (key *PublicKey) material() []byte {
	material := make([]byte, 0, publicMaterialSize)
	material = append(material, key.mldsa.Bytes()...)
	return append(material, key.ed25519...)
}

// JWK is a public key as published in a JSON Web Key Set. The key type follows the IETF
// drafts for ML-DSA and composite keys ("AKP"); the algorithm stays private until they are
// final (decision 0015).
type JWK struct {
	KeyType   string `json:"kty"`
	Algorithm string `json:"alg"`
	KeyID     string `json:"kid"`
	Use       string `json:"use"`
	// Public holds the ML-DSA-65 then the Ed25519 public key, in base64url.
	Public string `json:"pub"`
}

// JWK returns the key for publication in a JSON Web Key Set.
func (key *PublicKey) JWK() JWK {
	return JWK{
		KeyType:   "AKP",
		Algorithm: Algorithm,
		KeyID:     key.id,
		Use:       "sig",
		Public:    base64.RawURLEncoding.EncodeToString(key.material()),
	}
}

// splitEncoded checks the "<id>.<base64url material>" form and the material's size. Errors never
// quote the input, which may be a secret.
func splitEncoded(encoded string, materialSize int) (string, []byte, error) {
	id, text, found := strings.Cut(encoded, ".")
	if !found || !keyIDPattern.MatchString(id) {
		return "", nil, fmt.Errorf("%w: expected <id>.<key>, with an ID of letters, digits, '-' or '_'", ErrInvalidKey)
	}
	material, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil {
		return "", nil, fmt.Errorf("%w: key is not base64url", ErrInvalidKey)
	}
	if len(material) != materialSize {
		return "", nil, fmt.Errorf("%w: key is %d bytes, expected %d", ErrInvalidKey, len(material), materialSize)
	}
	return id, material, nil
}
