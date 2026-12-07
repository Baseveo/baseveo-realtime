// Package requestid carries the ID the gateway gives each request (decision 0016,
// baseveo-docs) into the service's context and log lines, so that the ID a client reports
// finds the request in every log.
package requestid

import (
	"context"
	"log/slog"
	"net/http"
	"regexp"
)

// Header is where the gateway puts the ID, in the request to the service and in the response
// to the client.
const Header = "X-Request-Id"

// pattern is what an ID may look like. The gateway sends 26 base32 characters; anything else,
// such as a value with a line break meant to forge log lines, is ignored.
var pattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type contextKey struct{}

// WithID returns ctx carrying id.
func WithID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, contextKey{}, id)
}

// FromContext returns the request ID ctx carries, or "".
func FromContext(ctx context.Context) string {
	// A context without an ID gives "", the zero value.
	id, _ := ctx.Value(contextKey{}).(string)
	return id
}

// Middleware puts the gateway's request ID into the context of the request it passes to next.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if id := request.Header.Get(Header); pattern.MatchString(id) {
			request = request.WithContext(WithID(request.Context(), id))
		}
		next.ServeHTTP(writer, request)
	})
}

// LogHandler adds a request_id attribute to every record logged with a context that carries
// one, such as slog.ErrorContext(request.Context(), ...).
func LogHandler(inner slog.Handler) slog.Handler {
	return logHandler{inner: inner}
}

type logHandler struct {
	inner slog.Handler
}

func (handler logHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return handler.inner.Enabled(ctx, level)
}

func (handler logHandler) Handle(ctx context.Context, record slog.Record) error {
	if id := FromContext(ctx); id != "" {
		record = record.Clone()
		record.AddAttrs(slog.String("request_id", id))
	}
	return handler.inner.Handle(ctx, record)
}

func (handler logHandler) WithAttrs(attributes []slog.Attr) slog.Handler {
	return logHandler{inner: handler.inner.WithAttrs(attributes)}
}

func (handler logHandler) WithGroup(name string) slog.Handler {
	return logHandler{inner: handler.inner.WithGroup(name)}
}
