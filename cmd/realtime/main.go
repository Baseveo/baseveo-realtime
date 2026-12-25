// Command realtime runs the Baseveo realtime service: row changes pushed over WebSockets to the
// clients allowed to see them.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-go/gatewayauth"
	"github.com/baseveo/baseveo-go/readiness"
	"github.com/baseveo/baseveo-go/requestid"
	"github.com/baseveo/baseveo-realtime/internal/accesstoken"
	"github.com/baseveo/baseveo-realtime/internal/changes"
	"github.com/baseveo/baseveo-realtime/internal/channels"
	"github.com/baseveo/baseveo-realtime/internal/config"
	"github.com/baseveo/baseveo-realtime/internal/health"
	"github.com/baseveo/baseveo-realtime/internal/postgres"
	"github.com/baseveo/baseveo-realtime/internal/socket"
)

// version is set at build time (-ldflags "-X main.version=v1.2.3") by the release image, and
// reported by /healthz and /readyz.
var version = "dev"

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 10 * time.Second
)

func main() {
	// Every log line written with a request's context carries the gateway's request ID. The
	// default handler cannot be wrapped: it writes through the log package, which SetDefault
	// sends back to slog.
	slog.SetDefault(slog.New(requestid.LogHandler(slog.NewTextHandler(os.Stderr, nil))))
	// "realtime healthcheck" tells whether the service running in the same container is ready: the
	// image holds no other program to ask it.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := readiness.Probe(context.Background(), config.Port(os.LookupEnv)); err != nil {
			slog.Error("healthcheck", "error", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	settings, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	signalContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ownerPool, err := pgxpool.New(signalContext, settings.OwnerDatabaseURL)
	if err != nil {
		return fmt.Errorf("create owner database pool: %w", err)
	}
	defer ownerPool.Close()
	if err := postgres.Migrate(signalContext, ownerPool); err != nil {
		return fmt.Errorf("migrate database: %w", err)
	}
	requestPool, err := pgxpool.New(signalContext, settings.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer requestPool.Close()
	// Visibility checks run the project's policies: a RESET ROLE in them must not reach the owner.
	if err := callerrole.CheckLoginRole(signalContext, requestPool); err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}

	credentials, err := postgres.NewCredentials(signalContext, settings.OwnerDatabaseURL)
	if err != nil {
		return fmt.Errorf("OWNER_DATABASE_URL: %w", err)
	}
	defer credentials.Close()

	logger := slog.Default()
	catalog := postgres.NewCatalog(requestPool, ownerPool, settings.Schema, settings.StatementTimeout)
	hub := changes.NewHub(catalog, logger)
	go changes.NewCredentialWatch(hub, credentials, time.Now, logger).Run(signalContext)
	stream := postgres.NewStream(settings.OwnerDatabaseURL, settings.Schema, logger)
	streamStopped := make(chan struct{})
	go func() {
		defer close(streamStopped)
		stream.Run(signalContext, hub)
	}()

	guard, err := gatewayauth.New(settings.GatewaySecret)
	if err != nil {
		return fmt.Errorf("create gateway guard: %w", err)
	}

	tokens, err := accesstoken.NewVerifier(settings.JWTPublicKeys, settings.JWTIssuer, time.Now)
	if err != nil {
		return fmt.Errorf("create access token verifier: %w", err)
	}

	// Health checks stay outside the guard: they carry no identity and reveal nothing but the
	// version.
	router := http.NewServeMux()
	router.Handle("GET /healthz", health.NewHandler("realtime", version))
	router.Handle("GET "+readiness.Path, readiness.NewHandler("realtime", version, logger,
		readiness.Check{Name: "database", Run: func(ctx context.Context) error {
			return errors.Join(requestPool.Ping(ctx), ownerPool.Ping(ctx))
		}},
		readiness.Check{Name: "replication", Run: stream.Check},
	))
	api := socket.Routes(socket.NewHandler(socket.Dependencies{
		Hub:                  hub,
		Catalog:              catalog,
		Tokens:               tokens,
		Credentials:          credentials,
		Now:                  time.Now,
		MaxSubscriptions:     settings.MaxSubscriptions,
		Logger:               logger,
		Channels:             channels.NewRegistry(rand.Text),
		Authorizer:           catalog,
		PublicChannels:       settings.PublicChannels,
		MaxMessagesPerSecond: settings.MaxMessagesPerSecond,
	}))
	router.Handle("/", guard.Wrap(api))

	address := ":" + settings.Port
	server := &http.Server{
		Addr:              address,
		Handler:           requestid.Middleware(router),
		ReadHeaderTimeout: readHeaderTimeout,
	}

	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("listening", "address", address, "schema", settings.Schema)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		stop()
		<-streamStopped
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-signalContext.Done():
	}

	// A fresh context: the signal context is already cancelled at this point. Shutdown does not
	// wait for hijacked WebSocket connections; they end with the process.
	shutdownContext, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	err = server.Shutdown(shutdownContext)
	<-streamStopped
	return err
}
