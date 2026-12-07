package httperror

import (
	"net/http"
	"strings"
)

// UnmatchedOption changes how WithJSONErrors answers requests no route serves.
type UnmatchedOption func(*unmatchedSettings)

type unmatchedSettings struct {
	expectedRoutes []string
}

// ExpectedRoutes lists routes in the "expected" field of the 404 answer. It suits a service
// with so few routes that naming them helps the client, such as realtime and its /websocket.
func ExpectedRoutes(routes ...string) UnmatchedOption {
	return func(settings *unmatchedSettings) {
		settings.expectedRoutes = routes
	}
}

// WithJSONErrors serves router, and answers requests no route serves with a JSON error like
// every other error of the API, instead of the router's plain text: 404 not_found with reason
// unknown_route, or 405 method_not_allowed with the accepted methods in Allow and "expected".
func WithJSONErrors(router *http.ServeMux, options ...UnmatchedOption) http.Handler {
	settings := unmatchedSettings{}
	for _, option := range options {
		option(&settings)
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if _, pattern := router.Handler(request); pattern != "" {
			router.ServeHTTP(writer, request)
			return
		}
		writeUnmatched(writer, request, router, settings)
	})
}

// writeUnmatched lets the router decide between 404 and 405, and which methods to put in
// Allow, then answers in JSON.
func writeUnmatched(writer http.ResponseWriter, request *http.Request, router *http.ServeMux, settings unmatchedSettings) {
	outcome := &statusRecorder{header: http.Header{}}
	router.ServeHTTP(outcome, request)
	switch outcome.status {
	case http.StatusNotFound:
		Write(writer, http.StatusNotFound, Response{
			Error:    "not_found",
			Reason:   "unknown_route",
			Message:  "no route " + request.Method + " " + request.URL.Path,
			Expected: settings.expectedRoutes,
		})
	case http.StatusMethodNotAllowed:
		allow := outcome.header.Get("Allow")
		writer.Header().Set("Allow", allow)
		Write(writer, http.StatusMethodNotAllowed, Response{
			Error:    "method_not_allowed",
			Message:  request.Method + " is not accepted on " + request.URL.Path,
			Expected: strings.Split(allow, ", "),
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
