package socket_test

import (
	"context"
	"errors"
	"fmt"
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

func (tokens) Verify(token string) (changes.SignedIn, error) {
	if token != "good" {
		return changes.SignedIn{}, errors.New("bad token")
	}
	return changes.SignedIn{UserID: "user-1", ExpiresAt: expiry}, nil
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

func TestHandshakeErrorsAnswerInJSON(t *testing.T) {
	tests := []struct {
		name           string
		request        *http.Request
		expectedStatus int
		expectedBody   string
	}{
		{
			name: "no identity", request: request("", ""), expectedStatus: http.StatusUnauthorized,
			expectedBody: `{"error":"unauthorized","reason":"missing_identity","message":"connect through the gateway with a valid apikey and token"}`,
		},
		{
			name: "not a WebSocket", request: request(callerrole.Anonymous, ""), expectedStatus: http.StatusUpgradeRequired,
			expectedBody: `{"error":"upgrade_required","reason":"not_a_websocket","message":"this endpoint only accepts WebSocket connections: send Connection: Upgrade and Upgrade: websocket","parameter":"Upgrade","expected":["websocket"]}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()

			socket.NewHandler(socket.Dependencies{Tokens: tokens{}}).ServeHTTP(recorder, test.request)

			assert.Equal(t, test.expectedStatus, recorder.Code)
			assert.Equal(t, "nosniff", recorder.Header().Get("X-Content-Type-Options"))
			assert.JSONEq(t, test.expectedBody, recorder.Body.String())
		})
	}
}

func TestBrokenWebSocketHandshakesAnswerInJSON(t *testing.T) {
	tests := []struct {
		name           string
		version        string
		key            string
		expectedStatus int
		expectedBody   string
	}{
		{
			name: "old protocol version", version: "8", key: "dGhlIHNhbXBsZSBub25jZQ==", expectedStatus: http.StatusUpgradeRequired,
			expectedBody: `{"error":"upgrade_required","reason":"unsupported_websocket_version","parameter":"Sec-WebSocket-Version",
				"message":"only version 13 of the WebSocket protocol is supported","expected":["13"]}`,
		},
		{
			name: "no key", version: "13", key: "", expectedStatus: http.StatusBadRequest,
			expectedBody: `{"error":"invalid_handshake","reason":"missing_websocket_key","parameter":"Sec-WebSocket-Key",
				"message":"the handshake needs a Sec-WebSocket-Key header"}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			upgrade := request(callerrole.Anonymous, "")
			upgrade.Header.Set("Connection", "Upgrade")
			upgrade.Header.Set("Upgrade", "websocket")
			upgrade.Header.Set("Sec-WebSocket-Version", test.version)
			if test.key != "" {
				upgrade.Header.Set("Sec-WebSocket-Key", test.key)
			}
			recorder := httptest.NewRecorder()

			socket.NewHandler(socket.Dependencies{Tokens: tokens{}}).ServeHTTP(recorder, upgrade)

			assert.Equal(t, test.expectedStatus, recorder.Code)
			assert.JSONEq(t, test.expectedBody, recorder.Body.String())
		})
	}
}

func TestHandshakeWithAnExpiredTokenSaysSo(t *testing.T) {
	recorder := httptest.NewRecorder()

	socket.NewHandler(socket.Dependencies{Tokens: expiredTokens{}}).ServeHTTP(recorder, request(callerrole.Authenticated, "Bearer old"))

	assert.Equal(t, http.StatusUnauthorized, recorder.Code)
	assert.JSONEq(t, `{"error":"invalid_token","reason":"token_expired","message":"the access token expired: refresh the session, then connect again"}`, recorder.Body.String())
}

func TestUnknownRoutesAnswerInJSON(t *testing.T) {
	recorder := httptest.NewRecorder()

	socket.Routes(socket.NewHandler(socket.Dependencies{Tokens: tokens{}})).ServeHTTP(recorder,
		httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/nope", nil))

	assert.Equal(t, http.StatusNotFound, recorder.Code)
	assert.JSONEq(t, `{"error":"not_found","reason":"unknown_route","message":"no route GET /nope","expected":["/websocket"]}`, recorder.Body.String())
}

func TestUnacceptedMethodsListTheAcceptedOnes(t *testing.T) {
	recorder := httptest.NewRecorder()

	socket.Routes(socket.NewHandler(socket.Dependencies{Tokens: tokens{}})).ServeHTTP(recorder,
		httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/websocket", nil))

	assert.Equal(t, http.StatusMethodNotAllowed, recorder.Code)
	assert.Equal(t, "GET, HEAD", recorder.Header().Get("Allow"))
	assert.JSONEq(t, `{"error":"method_not_allowed","message":"POST is not accepted on /websocket","expected":["GET","HEAD"]}`, recorder.Body.String())
}

// expiredTokens refuses every token as expired.
type expiredTokens struct{}

func (expiredTokens) Verify(string) (changes.SignedIn, error) {
	return changes.SignedIn{}, fmt.Errorf("verify: %w", changes.ErrTokenExpired)
}
