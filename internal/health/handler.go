// Package health exposes the liveness endpoint polled by the gateway and by orchestrators.
package health

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

type status struct {
	Service string `json:"service"`
	Status  string `json:"status"`
	Version string `json:"version"`
}

// NewHandler returns a handler that reports the named service as up, with the version it was
// built as: the release tag (v1.2.3) in published images, "dev" otherwise.
func NewHandler(serviceName, version string) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		if err := json.NewEncoder(writer).Encode(status{Service: serviceName, Status: "ok", Version: version}); err != nil {
			// The status code is already sent, so logging is the only thing left to do.
			slog.Warn("health response not written", "error", err)
		}
	})
}
