package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pymesaccountingadmin "github.com/HMB-research/open-accounting/internal/database/pymesaccountingadmin"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting/identity"
	pymesaccountingadminhttp "github.com/HMB-research/open-accounting/internal/pymesaccountingadminhttp"
	pymesaccountingdbguard "github.com/HMB-research/open-accounting/internal/pymesaccountingdbguard"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	databaseURL := os.Getenv("ACCOUNTING_ADMIN_DATABASE_URL")
	runtimeRole := os.Getenv("ACCOUNTING_RUNTIME_ROLE")
	ownerRole := os.Getenv("ACCOUNTING_OWNER_ROLE")
	if databaseURL == "" || runtimeRole == "" {
		return errors.New("ACCOUNTING_ADMIN_DATABASE_URL and ACCOUNTING_RUNTIME_ROLE are required")
	}
	databaseGuard, err := pymesaccountingdbguard.NewPymesAccountingCloudSQLGuard(
		databaseURL,
		os.Getenv("ACCOUNTING_DEPLOY_ENV"),
		pymesaccountingdbguard.PymesAccountingAdminAccess,
	)
	if err != nil {
		return fmt.Errorf("validate accounting admin database boundary: %w", err)
	}
	if err := databaseGuard.ValidateAdminRoles(runtimeRole, ownerRole); err != nil {
		return fmt.Errorf("validate accounting admin role boundary: %w", err)
	}
	migrationPath := os.Getenv("ACCOUNTING_TENANT_SCHEMA_MIGRATION_PATH")
	if migrationPath == "" {
		migrationPath = "/app/migrations/002_headless_tenant_schema.up.sql"
	}
	schemaSQL, err := pymesaccountingadmin.LoadTenantSchemaMigration(migrationPath)
	if err != nil {
		return err
	}
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return fmt.Errorf("parse accounting admin database URL: %w", err)
	}
	poolConfig.MaxConns = 2
	poolConfig.MinConns = 0
	poolConfig.MaxConnLifetime = 5 * time.Minute
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("connect accounting admin database: %w", err)
	}
	defer pool.Close()
	pingContext, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(pingContext); err != nil {
		return fmt.Errorf("ping accounting admin database: %w", err)
	}
	if err := databaseGuard.VerifySession(pingContext, pool); err != nil {
		return fmt.Errorf("verify accounting admin database boundary: %w", err)
	}
	provisioner, err := pymesaccountingadmin.New(pymesaccountingadmin.Config{
		Pool: pool, RuntimeRole: runtimeRole,
		OwnerRole:       ownerRole,
		TenantSchemaSQL: schemaSQL,
	})
	if err != nil {
		return err
	}

	operation := os.Getenv("ACCOUNTING_ADMIN_OPERATION")
	if operation == "" {
		operation = "provision"
	}
	switch operation {
	case "serve":
		return serveProvisioner(ctx, provisioner)
	case "provision":
		result, err := provisioner.Provision(
			ctx,
			os.Getenv("ACCOUNTING_ORGANIZATION_ID"),
			os.Getenv("ACCOUNTING_ORGANIZATION_DISPLAY_NAME"),
		)
		if err != nil {
			return err
		}
		// Only internal tenant identifiers are emitted. Organization IDs and
		// display names are deliberately absent from process output.
		return json.NewEncoder(os.Stdout).Encode(result)
	case "sync-runtime-grants":
		if err := provisioner.SyncRuntimeGrants(ctx); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]string{"status": "ready"})
	default:
		return fmt.Errorf("unsupported ACCOUNTING_ADMIN_OPERATION %q", operation)
	}
}

func serveProvisioner(
	ctx context.Context,
	provisioner *pymesaccountingadmin.Provisioner,
) error {
	authorizer, err := identity.NewEd25519Authorizer(
		identity.Ed25519AuthorizerConfig{
			Issuer:                os.Getenv("PYMES_INTERNAL_ISSUER"),
			JWKSJSON:              os.Getenv("PYMES_INTERNAL_JWKS_JSON"),
			Environment:           os.Getenv("PYMES_ENVIRONMENT"),
			AllowLegacyLocal:      os.Getenv("PYMES_ALLOW_LEGACY_INTERNAL_KEY_LOCAL") == "true",
			LegacyPublicKeyBase64: os.Getenv("PYMES_INTERNAL_PUBLIC_KEY_B64"),
			LegacyKeyID:           os.Getenv("PYMES_INTERNAL_KEY_ID"),
		},
	)
	if err != nil {
		return errors.New("pymes JWKS verifier configuration is required")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	server := &http.Server{
		Addr:              ":" + port,
		Handler:           pymesaccountingadminhttp.NewHandler(provisioner, authorizer),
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
			log.Printf("accounting admin shutdown: %v", err)
		}
	}()
	log.Printf("pymes accounting private provisioner listening on :%s", port)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
