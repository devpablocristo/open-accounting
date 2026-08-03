package pymesaccountingdbguard

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/jackc/pgx/v5"
)

const pymesAccountingCloudSQLSocket = "/cloudsql/pymes-dev-352318:us-central1:pymes-dev-db"

// PymesAccountingAccess identifies the privileged database entrypoint being
// guarded. Runtime connections do not use this guard.
type PymesAccountingAccess string

const (
	PymesAccountingMigrateAccess PymesAccountingAccess = "migrate"
	PymesAccountingAdminAccess   PymesAccountingAccess = "admin"
)

// PymesAccountingCloudSQLGuard is inactive for local development when no
// deployment environment is set. STG and PRD use an exact, fail-closed
// database, socket and role boundary.
type PymesAccountingCloudSQLGuard struct {
	enabled             bool
	deploymentEnvName   string
	expectedDatabase    string
	expectedSessionUser string
	expectedCurrentUser string
	expectedRuntimeRole string
}

// NewPymesAccountingCloudSQLGuard validates the connection string before a
// privileged entrypoint opens a pool. An empty environment preserves the
// existing local behavior; any non-empty environment other than stg or prd is
// rejected so a typo cannot disable the production boundary.
func NewPymesAccountingCloudSQLGuard(
	databaseURL string,
	environment string,
	access PymesAccountingAccess,
) (PymesAccountingCloudSQLGuard, error) {
	if environment == "" {
		return PymesAccountingCloudSQLGuard{}, nil
	}
	deploymentEnvName, err := accountingDeploymentEnvironmentName(access)
	if err != nil {
		return PymesAccountingCloudSQLGuard{}, err
	}
	if environment != "stg" && environment != "prd" {
		return PymesAccountingCloudSQLGuard{}, fmt.Errorf(
			"%s must be empty, stg, or prd",
			deploymentEnvName,
		)
	}

	guard := PymesAccountingCloudSQLGuard{
		enabled:             true,
		deploymentEnvName:   deploymentEnvName,
		expectedDatabase:    "pymes_v3_accounting_" + environment,
		expectedCurrentUser: "pymes_v3_accounting_owner_" + environment,
		expectedRuntimeRole: "pymes_v3_accounting_" + environment,
	}
	switch access {
	case PymesAccountingMigrateAccess:
		guard.expectedSessionUser = "pymes_v3_accounting_migrate_" + environment
	case PymesAccountingAdminAccess:
		guard.expectedSessionUser = "pymes_v3_accounting_admin_" + environment
	}

	if err := guard.validateURL(databaseURL); err != nil {
		return PymesAccountingCloudSQLGuard{}, err
	}
	return guard, nil
}

func accountingDeploymentEnvironmentName(
	access PymesAccountingAccess,
) (string, error) {
	switch access {
	case PymesAccountingMigrateAccess:
		return "PYMES_DEPLOY_ENV", nil
	case PymesAccountingAdminAccess:
		return "ACCOUNTING_DEPLOY_ENV", nil
	default:
		return "", errors.New("unsupported Pymes accounting database access")
	}
}

func (g PymesAccountingCloudSQLGuard) validateURL(databaseURL string) error {
	parsed, err := url.Parse(databaseURL)
	if err != nil {
		return errors.New("pymes accounting database URL is invalid")
	}
	if parsed.Scheme != "postgres" ||
		parsed.Opaque != "" ||
		parsed.Host != "" ||
		parsed.Fragment != "" ||
		parsed.ForceQuery ||
		parsed.EscapedPath() != "/"+g.expectedDatabase {
		return errors.New(
			"pymes accounting database URL must target the exact Cloud SQL database",
		)
	}
	if parsed.User == nil || parsed.User.Username() != g.expectedSessionUser {
		return errors.New(
			"pymes accounting database URL must use the exact session role",
		)
	}
	password, hasPassword := parsed.User.Password()
	if !hasPassword || password == "" {
		return errors.New("pymes accounting database URL must include a password")
	}

	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil || len(query) != 3 {
		return errors.New(
			"pymes accounting database URL must contain only the reviewed connection options",
		)
	}
	if !hasSingleValue(query, "host", pymesAccountingCloudSQLSocket) ||
		!hasSingleValue(query, "sslmode", "disable") ||
		!hasSingleValue(query, "options", "-c role="+g.expectedCurrentUser) {
		return errors.New(
			"pymes accounting database URL has an unexpected socket or connection option",
		)
	}
	return nil
}

func hasSingleValue(values url.Values, key, expected string) bool {
	actual, ok := values[key]
	return ok && len(actual) == 1 && actual[0] == expected
}

// ValidateAdminRoles prevents the privileged provisioner from applying grants
// to a role outside the selected Pymes environment.
func (g PymesAccountingCloudSQLGuard) ValidateAdminRoles(
	runtimeRole string,
	ownerRole string,
) error {
	if !g.enabled {
		return nil
	}
	if runtimeRole != g.expectedRuntimeRole {
		return fmt.Errorf(
			"ACCOUNTING_RUNTIME_ROLE does not match %s",
			g.deploymentEnvName,
		)
	}
	if ownerRole != g.expectedCurrentUser {
		return fmt.Errorf(
			"ACCOUNTING_OWNER_ROLE does not match %s",
			g.deploymentEnvName,
		)
	}
	return nil
}

type pymesAccountingSessionQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// VerifySession proves the database and PostgreSQL identities after connecting
// and before the caller executes migrations, grants or tenant provisioning.
func (g PymesAccountingCloudSQLGuard) VerifySession(
	ctx context.Context,
	querier pymesAccountingSessionQuerier,
) error {
	if !g.enabled {
		return nil
	}
	if querier == nil {
		return errors.New("pymes accounting database session is unavailable")
	}

	var databaseName, sessionUser, currentUser string
	if err := querier.QueryRow(
		ctx,
		"SELECT current_database(), session_user, current_user",
	).Scan(&databaseName, &sessionUser, &currentUser); err != nil {
		return fmt.Errorf("verify pymes accounting database session: %w", err)
	}
	if databaseName != g.expectedDatabase {
		return errors.New("connected pymes accounting database is unexpected")
	}
	if sessionUser != g.expectedSessionUser {
		return errors.New("connected pymes accounting session role is unexpected")
	}
	if currentUser != g.expectedCurrentUser {
		return errors.New("connected pymes accounting effective owner is unexpected")
	}
	return nil
}
