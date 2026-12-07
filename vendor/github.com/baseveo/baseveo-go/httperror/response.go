// Package httperror writes the JSON error responses of decision 0016 (baseveo-docs) that every
// Baseveo service shares: the response body itself, the 404 and 405 answers for requests no
// route serves, and the errors for a JSON request body that cannot be read.
package httperror

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

// Response is the body of a failed request, in the format of decision 0016: Error and Message
// always, the other fields only when they apply.
type Response struct {
	// Error is the stable code of the error, such as "not_found".
	Error string `json:"error"`
	// Reason narrows Error down, such as "unknown_route".
	Reason string `json:"reason,omitempty"`
	// Message explains the error to a person.
	Message string `json:"message"`
	// Parameter is the URL parameter at fault, or "body", or a field of the body.
	Parameter string `json:"parameter,omitempty"`
	// Position is the character, counted from 1, of Parameter where reading failed.
	Position int `json:"position,omitempty"`
	// Expected lists what was accepted at that place.
	Expected []string `json:"expected,omitempty"`
	// Suggestion is the known name closest to an unknown one, when one is close enough.
	Suggestion string `json:"suggestion,omitempty"`
}

// Write sends response as JSON with status. Headers set on writer before the call, such as
// Cache-Control or Allow, are kept.
func Write(writer http.ResponseWriter, status int, response Response) {
	writer.Header().Set("Content-Type", "application/json")
	// Messages may quote the request, such as its path; nosniff keeps browsers from rendering them.
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.WriteHeader(status)
	if err := json.NewEncoder(writer).Encode(response); err != nil {
		// The status code is already sent, so logging is the only thing left to do.
		slog.Warn("error response not written", "error", err)
	}
}
