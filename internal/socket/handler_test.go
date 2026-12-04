package socket_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/socket"
)

var expiry = time.Date(2026, 12, 4, 11, 0, 0, 0, time.UTC)

// tokens accepts only "good", for user-1.
type tokens struct{}

func (tokens) Verify(token string) (string, time.Time, error) {
	if token != "good" {
		return "", time.Time{}, errors.New("bad token")
	}
	return "user-1", expiry, nil
}

func request(role, authorization string) *http.Request {
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/websocket", nil)
	if role != "" {
		request.Header.Set(socket.RoleHeader, role)
	}
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	return request
}

func TestIdentifyUsesTheAPIKeyRole(t *testing.T) {
	tests := []struct {
		name string
		role string
	}{
		{name: "anon key", role: callerrole.Anonymous},
		{name: "service role key", role: callerrole.Service},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			baseline, user, err := socket.Identify(request(test.role, ""), tokens{})

			require.NoError(t, err)
			assert.Equal(t, callerrole.Caller{Role: test.role}, baseline)
			assert.Nil(t, user)
		})
	}
}

func TestIdentifyReadsTheUserTokenAndItsExpiry(t *testing.T) {
	baseline, user, err := socket.Identify(request(callerrole.Authenticated, "Bearer good"), tokens{})

	require.NoError(t, err)
	assert.Equal(t, callerrole.Caller{Role: callerrole.Anonymous}, baseline)
	assert.Equal(t, &changes.SignedIn{UserID: "user-1", ExpiresAt: expiry}, user)
}

func TestIdentifyRefusesRequestsWithoutAVerifiedIdentity(t *testing.T) {
	tests := []struct {
		name          string
		role          string
		authorization string
	}{
		{name: "no gateway header", role: ""},
		{name: "unknown role", role: "postgres"},
		{name: "authenticated without token", role: callerrole.Authenticated},
		{name: "authenticated with a bad token", role: callerrole.Authenticated, authorization: "Bearer forged"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := socket.Identify(request(test.role, test.authorization), tokens{})

			assert.Error(t, err)
		})
	}
}
