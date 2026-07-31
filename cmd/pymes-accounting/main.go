package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HMB-research/open-accounting/internal/accounting"
	pymesaccountingdb "github.com/HMB-research/open-accounting/internal/database/pymesaccounting"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	databaseURL := os.Getenv("ACCOUNTING_DATABASE_URL")
	key, err := pymesaccounting.PublicKeyFromBase64(os.Getenv("PYMES_INTERNAL_PUBLIC_KEY_B64"))
	if databaseURL == "" || err != nil || os.Getenv("PYMES_INTERNAL_ISSUER") == "" {
		log.Fatal("ACCOUNTING_DATABASE_URL and Pymes JWKS verifier configuration are required")
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	pingContext, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	defer cancelPing()
	if err := pool.Ping(pingContext); err != nil {
		log.Fatal(err)
	}
	boundary := pymesaccountingdb.NewBoundaryStore(pool)
	if err := boundary.EnsureGlobal(pingContext); err != nil {
		log.Fatal(err)
	}
	registry := pymesaccountingdb.NewTenantRegistry(pool, boundary)
	bridge := pymesaccounting.NewBridge(registry, accounting.NewRepository(pool), registry, boundary)
	address := os.Getenv("PORT")
	if address == "" {
		address = "8080"
	}
	server := &http.Server{
		Addr:              ":" + address,
		Handler:           pymesaccounting.NewHTTPHandler(bridge, pymesaccounting.Ed25519Authorizer{PublicKey: key, Issuer: os.Getenv("PYMES_INTERNAL_ISSUER")}, registry),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
