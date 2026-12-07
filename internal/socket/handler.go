// Package socket serves the realtime protocol over WebSockets, behind the gateway.
package socket

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/changes"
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

// ErrNoIdentity reports a request that did not come through the gateway.
var ErrNoIdentity = errors.New("no identity from the gateway")

// Dependencies are what the handler needs.
type Dependencies struct {
	Hub              *changes.Hub
	Catalog          changes.Catalog
	Tokens           changes.TokenVerifier
	Now              func() time.Time
	MaxSubscriptions int
	Logger           *slog.Logger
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
		userID, expiresAt, err := tokens.Verify(token)
		if err != nil {
			return callerrole.Caller{}, nil, err
		}
		return callerrole.Caller{Role: callerrole.Anonymous}, &changes.SignedIn{UserID: userID, ExpiresAt: expiresAt}, nil
	}
	return callerrole.Caller{}, nil, ErrNoIdentity
}

// ServeHTTP runs a connection until the client leaves, falls too far behind, or stops answering.
func (handler *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	baseline, user, err := Identify(request, handler.dependencies.Tokens)
	if errors.Is(err, changes.ErrTokenExpired) {
		// The gateway lets a token through until its last second; it may expire on the way here.
		writeError(writer, http.StatusUnauthorized, errorResponse{
			Error: "invalid_token", Reason: "token_expired", Message: "the access token expired: refresh the session, then connect again",
		})
		return
	}
	if err != nil {
		writeError(writer, http.StatusUnauthorized, errorResponse{
			Error: "unauthorized", Reason: "missing_identity", Message: "connect through the gateway with a valid apikey and token",
		})
		return
	}
	if !isWebSocketUpgrade(request) {
		// websocket.Accept would answer in plain text.
		writeError(writer, http.StatusUpgradeRequired, errorResponse{
			Error: "upgrade_required", Reason: "not_a_websocket", Parameter: "Upgrade", Expected: []string{"websocket"},
			Message: "this endpoint only accepts WebSocket connections: send Connection: Upgrade and Upgrade: websocket",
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
		Baseline:         baseline,
		User:             user,
		Catalog:          handler.dependencies.Catalog,
		Tokens:           handler.dependencies.Tokens,
		Now:              handler.dependencies.Now,
		MaxSubscriptions: handler.dependencies.MaxSubscriptions,
		OutboxSize:       outboxSize,
	})
	handler.dependencies.Hub.Add(session)
	defer handler.dependencies.Hub.Remove(session)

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

// write sends the session's messages in order and pings the client, which also notices an
// expired token while the connection is idle.
func (handler *Handler) write(ctx context.Context, stop context.CancelFunc, connection *websocket.Conn, session *changes.Session) {
	defer stop()
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-session.Overflowed():
			if err := connection.Close(websocket.StatusTryAgainLater, "too slow to read the changes"); err != nil {
				handler.dependencies.Logger.DebugContext(ctx, "close slow websocket", "error", err)
			}
			return
		case message := <-session.Outbox():
			writeContext, cancel := context.WithTimeout(ctx, writeTimeout)
			err := connection.Write(writeContext, websocket.MessageText, message)
			cancel()
			if err != nil {
				return
			}
		case <-ticker.C:
			session.Caller()
			pingContext, cancel := context.WithTimeout(ctx, writeTimeout)
			err := connection.Ping(pingContext)
			cancel()
			if err != nil {
				return
			}
		}
	}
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
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if _, pattern := router.Handler(request); pattern != "" {
			router.ServeHTTP(writer, request)
			return
		}
		writeUnmatched(writer, request, router)
	})
}

// writeUnmatched lets the router decide between 404 and 405, and which methods to put in
// Allow, then answers in JSON.
func writeUnmatched(writer http.ResponseWriter, request *http.Request, router *http.ServeMux) {
	outcome := &statusRecorder{header: http.Header{}}
	router.ServeHTTP(outcome, request)
	switch outcome.status {
	case http.StatusNotFound:
		writeError(writer, http.StatusNotFound, errorResponse{
			Error: "not_found", Reason: "unknown_route", Message: "no route " + request.Method + " " + request.URL.Path, Expected: []string{"/websocket"},
		})
	case http.StatusMethodNotAllowed:
		allow := outcome.header.Get("Allow")
		writer.Header().Set("Allow", allow)
		writeError(writer, http.StatusMethodNotAllowed, errorResponse{
			Error: "method_not_allowed", Message: request.Method + " is not accepted on " + request.URL.Path, Expected: strings.Split(allow, ", "),
		})
	default:
		// Redirects to the clean form of a path: nothing to translate.
		router.ServeHTTP(writer, request)
	}
}

// statusRecorder keeps the status and headers a handler writes, and drops its body.
type statusRecorder struct {
	header http.Header
	status int
}

func (recorder *statusRecorder) Header() http.Header { return recorder.header }

func (recorder *statusRecorder) WriteHeader(status int) { recorder.status = status }

func (recorder *statusRecorder) Write(body []byte) (int, error) {
	if recorder.status == 0 {
		recorder.status = http.StatusOK
	}
	return len(body), nil
}

// errorResponse is the error format of decision 0016 for the handshake.
type errorResponse struct {
	Error     string   `json:"error"`
	Reason    string   `json:"reason,omitempty"`
	Message   string   `json:"message"`
	Parameter string   `json:"parameter,omitempty"`
	Expected  []string `json:"expected,omitempty"`
}

func writeError(writer http.ResponseWriter, status int, response errorResponse) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(status)
	if err := json.NewEncoder(writer).Encode(response); err != nil {
		slog.Warn("response not written", "error", err)
	}
}
