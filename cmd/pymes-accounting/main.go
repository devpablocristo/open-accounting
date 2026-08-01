package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting/identity"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_URL")
	authorizer, err := identity.NewEd25519Authorizer(identity.Ed25519AuthorizerConfig{
		Issuer:                os.Getenv("PYMES_INTERNAL_ISSUER"),
		JWKSJSON:              os.Getenv("PYMES_INTERNAL_JWKS_JSON"),
		Environment:           os.Getenv("PYMES_ENVIRONMENT"),
		AllowLegacyLocal:      os.Getenv("PYMES_ALLOW_LEGACY_INTERNAL_KEY_LOCAL") == "true",
		LegacyPublicKeyBase64: os.Getenv("PYMES_INTERNAL_PUBLIC_KEY_B64"),
		LegacyKeyID:           os.Getenv("PYMES_INTERNAL_KEY_ID"),
	})
	if databaseURL == "" || err != nil {
		log.Fatal("ACCOUNTING_DATABASE_URL and Pymes JWKS verifier configuration are required")
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		log.Fatal("accounting database configuration is invalid")
	}
	defer pool.Close()
	pingContext, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	defer cancelPing()
	if err := pool.Ping(pingContext); err != nil {
		log.Fatal("accounting database is unavailable")
	}
	boundary := pymesaccountingdb.NewBoundaryStore(pool)
	if err := boundary.Ping(pingContext); err != nil {
		log.Fatal("headless accounting schema is not ready")
	}
	registry := pymesaccountingdb.NewTenantRegistry(pool)
	bridge := pymesaccounting.NewBridge(registry, boundary, boundary)
	address := os.Getenv("PORT")
	if address == "" {
		address = "8080"
	}
	server := &http.Server{
		Addr:              ":" + address,
		Handler:           pymesaccounting.NewHTTPHandler(bridge, authorizer),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownContext, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			10*time.Second,
		)
		defer cancel()
		if err := server.Shutdown(shutdownContext); err != nil {
			log.Printf("accounting shutdown: %v", err)
		}
	}()
	log.Printf("pymes accounting headless listening on :%s", address)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
