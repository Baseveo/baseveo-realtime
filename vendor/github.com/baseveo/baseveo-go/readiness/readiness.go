// Package readiness tells whether a service can serve requests now, which its liveness probe,
// GET /healthz, does not: that one answers as soon as the process listens, whatever the state of
// what it depends on.
package readiness

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Path is where services serve the handler.
const Path = "/readyz"

const (
	// checkTimeout bounds the checks, which run at the same time.
	checkTimeout = 2 * time.Second
	// reuse is how long a result serves the next requests, so that probes, however many, cost
	// the dependencies about one round of checks a second.
	reuse = time.Second
	// probeTimeout leaves a round of checks the time to end: a probe learns what is missing.
	probeTimeout = checkTimeout + time.Second
	// maximumAnswerBytes is far more than a service answers.
	maximumAnswerBytes = 16 << 10
)

// The values of status, for the service and for each check.
const (
	statusReady       = "ready"
	statusUnavailable = "unavailable"
)

// Check is one thing the service cannot serve requests without.
type Check struct {
	// Name is public: a word such as "database", never an address or a setting.
	Name string
	// Run returns an error when the dependency cannot be used. It must stop at the end of ctx.
	// The error is logged, and never sent.
	Run func(ctx context.Context) error
}

type answer struct {
	Service string            `json:"service"`
	Status  string            `json:"status"`
	Version string            `json:"version"`
	Checks  map[string]string `json:"checks,omitempty"`
}

type handler struct {
	service string
	version string
	logger  *slog.Logger
	checks  []Check

	// turn holds one token, taken to read or write the fields below: simultaneous requests wait
	// for the same round of checks. A channel rather than a mutex, for synctest to see the wait.
	turn    chan struct{}
	checked time.Time
	// failing holds the names of the checks that failed in the last round.
	failing map[string]bool
}

// NewHandler returns a handler that answers 200 when every check passes, and 503 otherwise, with
// the state of each check. It needs no authentication: it reveals nothing but the version and
// the names of the checks. A check that starts failing, or passes again, is logged once.
func NewHandler(service, version string, logger *slog.Logger, checks ...Check) http.Handler {
	return &handler{service: service, version: version, logger: logger, checks: checks, turn: make(chan struct{}, 1)}
}

func (handler *handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	failing := handler.currentlyFailing(request.Context())

	body := answer{Service: handler.service, Status: statusReady, Version: handler.version, Checks: map[string]string{}}
	code := http.StatusOK
	for _, check := range handler.checks {
		body.Checks[check.Name] = statusReady
		if failing[check.Name] {
			body.Checks[check.Name] = statusUnavailable
			body.Status = statusUnavailable
			code = http.StatusServiceUnavailable
		}
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(code)
	if err := json.NewEncoder(writer).Encode(body); err != nil {
		// The status code is already sent, so logging is the only thing left to do.
		handler.logger.WarnContext(request.Context(), "readiness response not written", "error", err)
	}
}

// currentlyFailing returns the names of the failing checks, from the last round if it is recent.
func (handler *handler) currentlyFailing(ctx context.Context) map[string]bool {
	handler.turn <- struct{}{}
	defer func() { <-handler.turn }()
	if !handler.checked.IsZero() && time.Since(handler.checked) < reuse {
		return handler.failing
	}

	// The result serves other requests too: this one going away must not make the checks fail.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), checkTimeout)
	defer cancel()
	results := make([]error, len(handler.checks))
	var running sync.WaitGroup
	for index, check := range handler.checks {
		running.Go(func() { results[index] = check.Run(ctx) })
	}
	running.Wait()

	// A new map, as the previous one may still be read by an earlier request.
	failing := map[string]bool{}
	for index, check := range handler.checks {
		err := results[index]
		switch {
		case err != nil:
			failing[check.Name] = true
			if !handler.failing[check.Name] {
				handler.logger.WarnContext(ctx, "not ready", "check", check.Name, "error", err)
			}
		case handler.failing[check.Name]:
			handler.logger.InfoContext(ctx, "ready again", "check", check.Name)
		}
	}
	handler.failing = failing
	handler.checked = time.Now()
	return failing
}

// Probe asks the service listening on port of this machine whether it is ready, for a container's
// health check: the images hold nothing but the service's binary, which must do it itself. The
// error names the checks that fail.
func Probe(ctx context.Context, port string) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", port)+Path, nil)
	if err != nil {
		return fmt.Errorf("create readiness request: %w", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("ask for readiness: %w", err)
	}
	defer response.Body.Close() //nolint:errcheck // Only read.
	if response.StatusCode == http.StatusOK {
		return nil
	}

	var body answer
	if err := json.NewDecoder(http.MaxBytesReader(nil, response.Body, maximumAnswerBytes)).Decode(&body); err != nil {
		return fmt.Errorf("not ready: status %d", response.StatusCode)
	}
	var failing []string
	for name, status := range body.Checks {
		if status != statusReady {
			failing = append(failing, name)
		}
	}
	slices.Sort(failing)
	return fmt.Errorf("not ready: status %d, failing: %s", response.StatusCode, strings.Join(failing, ", "))
}
