// Package socket serves the realtime protocol over WebSockets, behind the gateway.
package socket

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-go/httperror"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// Headers the gateway sets once it has checked the API key and the user token.
const (
	RoleHeader = "X-Baseveo-Role"
)

const (
	readLimit    = 64 << 10
	outboxSize   = 256
	pingInterval = 30 * time.Second
	writeTimeout = 10 * time.Second
)

// StatusSessionEnded closes a connection whose session of a server-rendered application is over:
// connecting again needs a new token from the application.
const StatusSessionEnded websocket.StatusCode = 4001

// ErrNoIdentity reports a request that did not come through the gateway.
var ErrNoIdentity = errors.New("no identity from the gateway")

// Dependencies are what the handler needs.
type Dependencies struct {
	Hub              *changes.Hub
	Catalog          changes.Catalog
	Tokens           changes.TokenVerifier
	Credentials      changes.CredentialChecker
	Now              func() time.Time
	MaxSubscriptions int
	Logger           *slog.Logger
	Channels         *channels.Registry
	Authorizer       channels.Authorizer
	// PublicChannels lets clients join channels that are not private.
	PublicChannels       bool
	MaxMessagesPerSecond int
}

// Handler upgrades requests to WebSockets and runs one session per connection.
type Handler struct {
	dependencies Dependencies
}

// NewHandler returns the handler.
func NewHandler(dependencies Dependencies) *Handler {
	return &Handler{dependencies: dependencies}
}

// Identify reads who opens the connection. The gateway's role header gives the API key's role.
// When it says authenticated, the gateway has checked a user token in the Authorization header;
// it is read again here for its expiry, and the connection falls back to anon once it expires.
func Identify(request *http.Request, tokens changes.TokenVerifier) (callerrole.Caller, *changes.SignedIn, error) {
	role := request.Header.Get(RoleHeader)
	switch role {
	case callerrole.Anonymous, callerrole.Service:
		return callerrole.Caller{Role: role}, nil, nil
	case callerrole.Authenticated:
		token, found := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
		if !found {
			return callerrole.Caller{}, nil, ErrNoIdentity
		}
		user, err := tokens.Verify(token)
		if err != nil {
			return callerrole.Caller{}, nil, err
		}
		if user.CredentialID != "" {
			// A realtime token goes in an auth message, where its session is checked.
			return callerrole.Caller{}, nil, ErrNoIdentity
		}
		return callerrole.Caller{Role: callerrole.Anonymous}, &user, nil
	}
	return callerrole.Caller{}, nil, ErrNoIdentity
}

// ServeHTTP runs a connection until the client leaves, falls too far behind, or stops answering.
func (handler *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	baseline, user, err := Identify(request, handler.dependencies.Tokens)
	if errors.Is(err, changes.ErrTokenExpired) {
		// The gateway lets a token through until its last second; it may expire on the way here.
		httperror.Write(writer, http.StatusUnauthorized, httperror.Response{
			Error: "invalid_token", Reason: "token_expired", Message: "the access token expired: refresh the session, then connect again",
		})
		return
	}
	if err != nil {
		httperror.Write(writer, http.StatusUnauthorized, httperror.Response{
			Error: "unauthorized", Reason: "missing_identity", Message: "connect through the gateway with a valid apikey and token",
		})
		return
	}
	if !isWebSocketUpgrade(request) {
		// websocket.Accept would answer in plain text.
		httperror.Write(writer, http.StatusUpgradeRequired, httperror.Response{
			Error: "upgrade_required", Reason: "not_a_websocket", Parameter: "Upgrade", Expected: []string{"websocket"},
			Message: "this endpoint only accepts WebSocket connections: send Connection: Upgrade and Upgrade: websocket",
		})
		return
	}

	// websocket.Accept would also answer these in plain text.
	if request.Header.Get("Sec-WebSocket-Version") != "13" {
		writer.Header().Set("Sec-WebSocket-Version", "13")
		httperror.Write(writer, http.StatusUpgradeRequired, httperror.Response{
			Error: "upgrade_required", Reason: "unsupported_websocket_version", Parameter: "Sec-WebSocket-Version", Expected: []string{"13"},
			Message: "only version 13 of the WebSocket protocol is supported",
		})
		return
	}
	if request.Header.Get("Sec-WebSocket-Key") == "" {
		httperror.Write(writer, http.StatusBadRequest, httperror.Response{
			Error: "invalid_handshake", Reason: "missing_websocket_key", Parameter: "Sec-WebSocket-Key",
			Message: "the handshake needs a Sec-WebSocket-Key header",
		})
		return
	}

	// The origin is not checked: the connection carries no cookie or other ambient credential,
	// only the API key and token the page itself sends, so another site gains nothing by
	// opening it from a visitor's browser.
	connection, err := websocket.Accept(writer, request, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		handler.dependencies.Logger.WarnContext(request.Context(), "websocket handshake failed", "error", err)
		return
	}
	defer func() {
		if err := connection.CloseNow(); err != nil && !errors.Is(err, net.ErrClosed) {
			handler.dependencies.Logger.DebugContext(request.Context(), "close websocket", "error", err)
		}
	}()
	connection.SetReadLimit(readLimit)

	session := changes.NewSession(changes.SessionOptions{
		Baseline:             baseline,
		User:                 user,
		Catalog:              handler.dependencies.Catalog,
		Tokens:               handler.dependencies.Tokens,
		Credentials:          handler.dependencies.Credentials,
		Now:                  handler.dependencies.Now,
		MaxSubscriptions:     handler.dependencies.MaxSubscriptions,
		OutboxSize:           outboxSize,
		Channels:             handler.dependencies.Channels,
		Authorizer:           handler.dependencies.Authorizer,
		PublicChannels:       handler.dependencies.PublicChannels,
		MaxMessagesPerSecond: handler.dependencies.MaxMessagesPerSecond,
	})
	handler.dependencies.Hub.Add(session)
	defer handler.dependencies.Hub.Remove(session)
	defer session.LeaveChannels()

	ctx, cancel := context.WithCancel(request.Context())
	defer cancel()
	go handler.write(ctx, cancel, connection, session)

	for {
		messageType, data, err := connection.Read(ctx)
		if err != nil {
			return
		}
		if messageType != websocket.MessageText {
			if err := connection.Close(websocket.StatusUnsupportedData, "send JSON text messages"); err != nil {
				handler.dependencies.Logger.DebugContext(ctx, "close websocket", "error", err)
			}
			return
		}
		session.Handle(ctx, data)
	}
}

// closeEnded closes the connection of a session of a server-rendered application that is over, or
// could not be checked. What was queued for it is dropped.
func (handler *Handler) closeEnded(ctx context.Context, connection *websocket.Conn, session *changes.Session) {
	// Now, and not after the client answered the close, which can take seconds.
	session.LeaveChannels()
	status, reason := StatusSessionEnded, "the session ended"
	if errors.Is(session.EndReason(), changes.ErrSessionUnchecked) {
		status, reason = websocket.StatusTryAgainLater, "the session could not be checked"
	}
	if err := connection.Close(status, reason); err != nil {
		handler.dependencies.Logger.DebugContext(ctx, "close websocket of an ended session", "error", err)
	}
}

// write sends the session's messages in order and pings the client. The ping also notices an
// expired token while the connection is idle.
func (handler *Handler) write(ctx context.Context, stop context.CancelFunc, connection *websocket.Conn, session *changes.Session) {
	defer stop()
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-session.Ended().Done():
			handler.closeEnded(ctx, connection, session)
			return
		case <-session.Overflowed():
			if err := connection.Close(websocket.StatusTryAgainLater, "too slow to read the changes"); err != nil {
				handler.dependencies.Logger.DebugContext(ctx, "close slow websocket", "error", err)
			}
			return
		case message := <-session.Outbox():
			if !session.MayDeliver(message) {
				continue
			}
			err := untilEnded(ctx, session, func(ctx context.Context) error {
				return connection.Write(ctx, websocket.MessageText, message.Data)
			})
			if err != nil {
				return
			}
		case <-ticker.C:
			// Notices an expired token, and closes the private channels it no longer opens.
			session.Refresh(ctx)
			if err := untilEnded(ctx, session, connection.Ping); err != nil {
				return
			}
		}
	}
}

// untilEnded runs one exchange with the client, at most writeTimeout. A session that ends
// meanwhile interrupts it, which cuts the connection: a client that reads slowly must not get the
// rest later.
func untilEnded(ctx context.Context, session *changes.Session, exchange func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	stop := context.AfterFunc(session.Ended(), cancel)
	defer stop()
	return exchange(ctx)
}

// isWebSocketUpgrade reports whether request asks to switch to the WebSocket protocol.
func isWebSocketUpgrade(request *http.Request) bool {
	return headerHasToken(request.Header, "Connection", "upgrade") && headerHasToken(request.Header, "Upgrade", "websocket")
}

// headerHasToken reports whether one of the comma-separated values of header name is token.
func headerHasToken(header http.Header, name, token string) bool {
	for _, value := range header.Values(name) {
		for part := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// Routes serves the WebSocket endpoint, and answers requests no route serves with a JSON error
// like every other error of the API, instead of the router's plain text.
func Routes(handler *Handler) http.Handler {
	router := http.NewServeMux()
	router.Handle("GET /websocket", handler)
	return httperror.WithJSONErrors(router, httperror.ExpectedRoutes("/websocket"))
}
