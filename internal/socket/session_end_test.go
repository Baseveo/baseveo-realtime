package socket_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/channels"
	"github.com/baseveo/baseveo-realtime/internal/socket"
)

// pageTokens accepts the credential itself as a realtime token.
type pageTokens struct{}

func (pageTokens) Verify(token string) (changes.SignedIn, error) {
	return changes.SignedIn{UserID: "user-1", ExpiresAt: time.Now().Add(5 * time.Minute), CredentialID: token}, nil
}

type openCredentials struct {
	mutex   sync.Mutex
	revoked bool
	failure error
}

func (credentials *openCredentials) OpenCredentials(_ context.Context, ids []string) (map[string]bool, error) {
	credentials.mutex.Lock()
	defer credentials.mutex.Unlock()
	open := map[string]bool{}
	for _, id := range ids {
		open[id] = !credentials.revoked
	}
	return open, credentials.failure
}

func (credentials *openCredentials) IsOpen(ctx context.Context, id string) (bool, error) {
	open, err := credentials.OpenCredentials(ctx, []string{id})
	return open[id], err
}

func (credentials *openCredentials) revoke() {
	credentials.mutex.Lock()
	defer credentials.mutex.Unlock()
	credentials.revoked = true
}

// startSocket serves the real handler over the loopback, and returns how to connect to it.
func startSocket(t *testing.T, credentials *openCredentials) (connect func() *websocket.Conn, watch *changes.CredentialWatch) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	hub := changes.NewHub(nil, logger)
	handler := socket.NewHandler(socket.Dependencies{
		Hub: hub, Tokens: pageTokens{}, Credentials: credentials, Now: time.Now, MaxSubscriptions: 10, Logger: logger,
		Channels: channels.NewRegistry(func() string { return "ref" }), PublicChannels: true, MaxMessagesPerSecond: 1000,
	})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		request.Header.Set(socket.RoleHeader, callerrole.Anonymous)
		handler.ServeHTTP(writer, request)
	}))
	t.Cleanup(server.Close)
	connect = func() *websocket.Conn {
		connection, response, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		require.NoError(t, err)
		if response.Body != nil {
			_ = response.Body.Close()
		}
		t.Cleanup(func() { _ = connection.CloseNow() })
		return connection
	}
	return connect, changes.NewCredentialWatch(hub, credentials, time.Now, logger)
}

func write(t *testing.T, connection *websocket.Conn, message string) {
	t.Helper()
	require.NoError(t, connection.Write(t.Context(), websocket.MessageText, []byte(message)))
}

func read(t *testing.T, connection *websocket.Conn) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, data, err := connection.Read(ctx)
	return string(data), err
}

func TestARevocationClosesTheConnectionOfThePage(t *testing.T) {
	credentials := &openCredentials{}
	connect, watch := startSocket(t, credentials)
	page, anonymous := connect(), connect()
	write(t, page, `{"type":"auth","access_token":"credential"}`)
	answer, err := read(t, page)
	require.NoError(t, err)
	require.Contains(t, answer, `"authenticated"`)
	write(t, anonymous, `{"type":"ping","ref":"1"}`)
	_, err = read(t, anonymous)
	require.NoError(t, err)

	credentials.revoke()
	watch.Check(t.Context())
	_, err = read(t, page)
	write(t, anonymous, `{"type":"ping","ref":"2"}`)
	pong, anonymousErr := read(t, anonymous)

	assert.Equal(t, socket.StatusSessionEnded, websocket.CloseStatus(err))
	require.NoError(t, anonymousErr)
	assert.Contains(t, pong, `"2"`)
}

func TestATokenThatCannotBeCheckedAsksToTryAgain(t *testing.T) {
	connect, _ := startSocket(t, &openCredentials{failure: assert.AnError})
	page := connect()

	write(t, page, `{"type":"auth","access_token":"credential"}`)
	_, err := read(t, page)

	assert.Equal(t, websocket.StatusTryAgainLater, websocket.CloseStatus(err))
}

// A page that does not read leaves the server waiting in the middle of a message.
func TestARevocationInterruptsAMessageBeingWritten(t *testing.T) {
	credentials := &openCredentials{}
	connect, watch := startSocket(t, credentials)
	page, sender := connect(), connect()
	write(t, page, `{"type":"auth","access_token":"credential"}`)
	_, err := read(t, page)
	require.NoError(t, err)
	write(t, page, `{"type":"join","id":"a","topic":"room"}`)
	write(t, sender, `{"type":"join","id":"a","topic":"room"}`)
	payload := strings.Repeat("a", 60_000)
	for range 200 {
		write(t, sender, `{"type":"broadcast","id":"a","event":"big","payload":{"text":"`+payload+`"}}`)
	}
	write(t, sender, `{"type":"ping"}`)
	time.Sleep(200 * time.Millisecond)

	credentials.revoke()
	startedAt := time.Now()
	watch.Check(t.Context())
	page.SetReadLimit(1 << 20)
	received := 0
	for err == nil {
		_, err = read(t, page)
		received++
	}

	assert.Less(t, received, 200, "messages were still sent after the revocation")
	assert.Less(t, time.Since(startedAt), 5*time.Second)
}
