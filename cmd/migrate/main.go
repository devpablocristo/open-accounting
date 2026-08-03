package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	pymesaccountingdbguard "github.com/HMB-research/open-accounting/internal/pymesaccountingdbguard"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

type migrationDB interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Begin(ctx context.Context) (pgx.Tx, error)
}

type migrationPool interface {
	migrationDB
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Ping(ctx context.Context) error
	Close()
}

var newMigrationPool = openMigrationPool

func openMigrationPool(ctx context.Context, databaseURL string) (migrationPool, error) {
	return pgxpool.New(ctx, databaseURL)
}

var (
	exitMigrationProcess = os.Exit
	fatalMigrationError  = defaultFatalMigrationError
)

func defaultFatalMigrationError(err error) {
	log.WithLevel(zerolog.FatalLevel).Err(err).Msg("Migration failed")
	exitMigrationProcess(1)
}

func main() {
	// Configure logging
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr})

	if err := runMigrationCLI(context.Background(), os.Args[1:], os.Getenv); err != nil {
		fatalMigrationError(err)
	}
}

func runMigrationCLI(ctx context.Context, args []string, getenv func(string) string) error {
	// Parse flags
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	var (
		dbURL           = flags.String("db", "", "Database URL (or set DATABASE_URL env)")
		migrationsPath  = flags.String("path", "migrations", "Path to migrations directory")
		migrationsTable = flags.String("table", "schema_migrations", "Migration metadata table")
		direction       = flags.String("direction", "up", "Migration direction: up or down")
		steps           = flags.Int("steps", 0, "Number of migrations to apply (0 = all)")
	)
	if err := flags.Parse(args); err != nil {
		return err
	}

	// Get database URL
	databaseURL := *dbURL
	if databaseURL == "" {
		databaseURL = getenv("DATABASE_URL")
	}
	if databaseURL == "" {
		return fmt.Errorf("missing database URL: use -db flag or set DATABASE_URL env")
	}
	databaseGuard, err := pymesaccountingdbguard.NewPymesAccountingCloudSQLGuard(
		databaseURL,
		getenv("PYMES_DEPLOY_ENV"),
		pymesaccountingdbguard.PymesAccountingMigrateAccess,
	)
	if err != nil {
		return fmt.Errorf("validate accounting migration database boundary: %w", err)
	}

	// Connect to database
	pool, err := newMigrationPool(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer pool.Close()

	// Test connection
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("failed to ping database: %w", err)
	}
	if err := databaseGuard.VerifySession(ctx, pool); err != nil {
		return fmt.Errorf("verify accounting migration database boundary: %w", err)
	}
	log.Info().Msg("Connected to database")

	// Ensure migrations table exists
	if _, err := migrationTableIdentifier(*migrationsTable); err != nil {
		return err
	}
	if err := ensureMigrationsTableNamed(ctx, pool, *migrationsTable); err != nil {
		return fmt.Errorf("failed to create migrations table: %w", err)
	}

	// Run migrations
	switch *direction {
	case "up":
		if err := migrateUpNamed(ctx, pool, *migrationsPath, *steps, *migrationsTable); err != nil {
			return fmt.Errorf("migration up failed: %w", err)
		}
	case "down":
		if err := migrateDownNamed(ctx, pool, *migrationsPath, *steps, *migrationsTable); err != nil {
			return fmt.Errorf("migration down failed: %w", err)
		}
	default:
		return fmt.Errorf("invalid direction %q: use 'up' or 'down'", *direction)
	}

	log.Info().Msg("Migration completed successfully")
	return nil
}

func ensureMigrationsTable(ctx context.Context, pool migrationDB) error {
	return ensureMigrationsTableNamed(ctx, pool, "schema_migrations")
}

func ensureMigrationsTableNamed(ctx context.Context, pool migrationDB, table string) error {
	identifier, err := migrationTableIdentifier(table)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			version VARCHAR(255) PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`, identifier))
	return err
}

func getAppliedMigrations(ctx context.Context, pool migrationDB) (map[string]bool, error) {
	return getAppliedMigrationsNamed(ctx, pool, "schema_migrations")
}

func getAppliedMigrationsNamed(ctx context.Context, pool migrationDB, table string) (map[string]bool, error) {
	identifier, err := migrationTableIdentifier(table)
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, fmt.Sprintf("SELECT version FROM %s ORDER BY version", identifier))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	applied := make(map[string]bool)
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			return nil, err
		}
		applied[version] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return applied, nil
}

func getMigrationFiles(path, suffix string) ([]string, error) {
	pattern := filepath.Join(path, fmt.Sprintf("*%s.sql", suffix))
	files, err := filepath.Glob(pattern)
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func extractVersion(filename string) string {
	base := filepath.Base(filename)
	// Remove .up.sql or .down.sql suffix
	base = strings.TrimSuffix(base, ".up.sql")
	base = strings.TrimSuffix(base, ".down.sql")
	return base
}

func migrateUp(ctx context.Context, pool migrationDB, path string, steps int) error {
	return migrateUpNamed(ctx, pool, path, steps, "schema_migrations")
}

func migrateUpNamed(ctx context.Context, pool migrationDB, path string, steps int, table string) error {
	identifier, err := migrationTableIdentifier(table)
	if err != nil {
		return err
	}
	applied, err := getAppliedMigrationsNamed(ctx, pool, table)
	if err != nil {
		return fmt.Errorf("get applied migrations: %w", err)
	}

	files, err := getMigrationFiles(path, ".up")
	if err != nil {
		return fmt.Errorf("get migration files: %w", err)
	}

	count := 0
	for _, file := range files {
		version := extractVersion(file)
		if applied[version] {
			log.Debug().Str("version", version).Msg("Already applied, skipping")
			continue
		}

		if steps > 0 && count >= steps {
			break
		}

		log.Info().Str("version", version).Str("file", file).Msg("Applying migration")

		content, err := os.ReadFile(file)
		if err != nil {
			return fmt.Errorf("read migration file %s: %w", file, err)
		}

		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin transaction: %w", err)
		}

		if _, err := tx.Exec(ctx, string(content)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("execute migration %s: %w", version, err)
		}

		if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (version) VALUES ($1)", identifier), version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", version, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", version, err)
		}

		log.Info().Str("version", version).Msg("Migration applied successfully")
		count++
	}

	if count == 0 {
		log.Info().Msg("No migrations to apply")
	} else {
		log.Info().Int("count", count).Msg("Migrations applied")
	}

	return nil
}

func migrateDown(ctx context.Context, pool migrationDB, path string, steps int) error {
	return migrateDownNamed(ctx, pool, path, steps, "schema_migrations")
}

func migrateDownNamed(ctx context.Context, pool migrationDB, path string, steps int, table string) error {
	identifier, err := migrationTableIdentifier(table)
	if err != nil {
		return err
	}
	applied, err := getAppliedMigrationsNamed(ctx, pool, table)
	if err != nil {
		return fmt.Errorf("get applied migrations: %w", err)
	}

	files, err := getMigrationFiles(path, ".down")
	if err != nil {
		return fmt.Errorf("get migration files: %w", err)
	}

	// Reverse order for down migrations
	sort.Sort(sort.Reverse(sort.StringSlice(files)))

	if steps == 0 {
		steps = 1 // Default to rolling back one migration
	}

	count := 0
	for _, file := range files {
		version := extractVersion(file)
		if !applied[version] {
			log.Debug().Str("version", version).Msg("Not applied, skipping")
			continue
		}

		if count >= steps {
			break
		}

		log.Info().Str("version", version).Str("file", file).Msg("Rolling back migration")

		content, err := os.ReadFile(file)
		if err != nil {
			return fmt.Errorf("read migration file %s: %w", file, err)
		}

		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin transaction: %w", err)
		}

		if _, err := tx.Exec(ctx, string(content)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("execute rollback %s: %w", version, err)
		}

		if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE version = $1", identifier), version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("remove migration record %s: %w", version, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit rollback %s: %w", version, err)
		}

		log.Info().Str("version", version).Msg("Migration rolled back successfully")
		count++
	}

	if count == 0 {
		log.Info().Msg("No migrations to roll back")
	} else {
		log.Info().Int("count", count).Msg("Migrations rolled back")
	}

	return nil
}

func migrationTableIdentifier(value string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("migration table name is required")
	}
	for index, character := range value {
		isLetter := character >= 'a' && character <= 'z'
		isDigit := character >= '0' && character <= '9'
		if (!isLetter && !isDigit && character != '_') || (index == 0 && !isLetter) {
			return "", fmt.Errorf("invalid migration table name %q", value)
		}
	}
	return value, nil
}
