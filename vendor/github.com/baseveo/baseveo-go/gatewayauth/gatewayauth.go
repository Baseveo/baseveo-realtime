// Package gatewayauth lets only the gateway call a service. Services trust the identity
// headers the gateway sets (X-Baseveo-Role, X-Baseveo-User-Id), so anything else that can reach
// them, such as another container or a port opened by mistake, must be refused. The gateway
// sends each service its own secret, so a compromised service cannot call another one either.
package gatewayauth

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

// SecretHeader carries the service's secret from the gateway. The gateway removes any value a
// client sends, as it does for every X-Baseveo- header.
const SecretHeader = "X-Baseveo-Gateway-Secret" //nolint:gosec // G101: the name of a header, not a credential

// MinimumSecretBytes matches the API keys' floor, so a secret cannot be guessed.
const MinimumSecretBytes = 32

// ErrWeakSecret reports a secret shorter than MinimumSecretBytes.
var ErrWeakSecret = errors.New("gateway secret too short")

// ErrPlaceholderSecret reports a secret copied from an example file, which is public.
var ErrPlaceholderSecret = errors.New("gateway secret is an example value")

// placeholderMarker is the word every example key and secret of Baseveo contains, so that a
// copied example file is refused instead of starting with values anyone can read.
const placeholderMarker = "change-me"

// IsPlaceholder reports whether value is an example value that must be replaced, whatever its
// case. The gateway and the dashboard apply the same rule to the API keys.
func IsPlaceholder(value string) bool {
	return strings.Contains(strings.ToLower(value), placeholderMarker)
}

// Guard checks that requests carry the service's secret.
type Guard struct {
	secret []byte
}

// New returns a guard for secret, which must be at least MinimumSecretBytes long and not an
// example value.
func New(secret string) (Guard, error) {
	if len(secret) < MinimumSecretBytes {
		return Guard{}, fmt.Errorf("%w: use at least %d bytes", ErrWeakSecret, MinimumSecretBytes)
	}
	if IsPlaceholder(secret) {
		return Guard{}, fmt.Errorf("%w: generate one with openssl rand -base64 48", ErrPlaceholderSecret)
	}
	return Guard{secret: []byte(secret)}, nil
}

// Wrap runs next only for requests carrying exactly one copy of the secret, and removes it
// first so that next never sees or logs it. Others get 401, the answer services already give
// to a request without identity.
func (guard Guard) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		values := request.Header.Values(SecretHeader)
		// The comparison takes the same time whatever the value, so timing reveals nothing
		// about the secret beyond its length.
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), guard.secret) != 1 {
			refuse(writer)
			return
		}
		request.Header.Del(SecretHeader)
		next.ServeHTTP(writer, request)
	})
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func refuse(writer http.ResponseWriter) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(http.StatusUnauthorized)
	response := errorResponse{Error: "missing_identity", Message: "requests must come through the gateway"}
	if err := json.NewEncoder(writer).Encode(response); err != nil {
		slog.Warn("refusal not written", "error", err)
	}
}
