// Command realtime runs the Baseforge realtime service.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/marcforlacroix/baseforge-realtime/internal/health"
)

const (
	defaultPort       = "8003"
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 10 * time.Second
)

func main() {
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	address := ":" + portFromEnvironment()

	router := http.NewServeMux()
	router.Handle("GET /healthz", health.NewHandler("realtime"))

	server := &http.Server{
		Addr:              address,
		Handler:           router,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	signalContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("listening", "address", address)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-signalContext.Done():
	}

	// A fresh context: the signal context is already cancelled at this point.
	shutdownContext, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	return server.Shutdown(shutdownContext)
}

// portFromEnvironment lets orchestrators override the port while keeping
// distinct defaults so every service can run side by side on one machine.
func portFromEnvironment() string {
	if port := os.Getenv("PORT"); port != "" {
		return port
	}
	return defaultPort
}
