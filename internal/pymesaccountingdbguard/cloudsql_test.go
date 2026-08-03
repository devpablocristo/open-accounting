package pymesaccountingdbguard

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestPymesAccountingCloudSQLGuardAcceptsReviewedTargets(t *testing.T) {
	tests := []struct {
		name        string
		environment string
		access      PymesAccountingAccess
		sessionRole string
	}{
		{
			name:        "STG migration",
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
			sessionRole: "pymes_v3_accounting_migrate_stg",
		},
		{
			name:        "PRD admin",
			environment: "prd",
			access:      PymesAccountingAdminAccess,
			sessionRole: "pymes_v3_accounting_admin_prd",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			guard, err := NewPymesAccountingCloudSQLGuard(
				reviewedPymesAccountingURL(test.environment, test.sessionRole),
				test.environment,
				test.access,
			)
			if err != nil {
				t.Fatalf("NewPymesAccountingCloudSQLGuard() error = %v", err)
			}
			if !guard.enabled {
				t.Fatal("production guard is disabled")
			}
		})
	}
}

func TestPymesAccountingCloudSQLGuardPreservesLocalBehavior(t *testing.T) {
	guard, err := NewPymesAccountingCloudSQLGuard(
		"postgres://local:anything@127.0.0.1:5432/openaccounting",
		"",
		PymesAccountingMigrateAccess,
	)
	if err != nil {
		t.Fatalf("local guard error = %v", err)
	}
	if guard.enabled {
		t.Fatal("local guard must remain disabled without PYMES_DEPLOY_ENV")
	}
	if err := guard.ValidateAdminRoles("", ""); err != nil {
		t.Fatalf("local role validation changed behavior: %v", err)
	}
	if err := guard.VerifySession(context.Background(), nil); err != nil {
		t.Fatalf("local session validation changed behavior: %v", err)
	}
}

func TestPymesAccountingCloudSQLGuardRejectsUnexpectedTargets(t *testing.T) {
	valid := reviewedPymesAccountingURL(
		"stg",
		"pymes_v3_accounting_migrate_stg",
	)
	tests := []struct {
		name        string
		databaseURL string
		environment string
		access      PymesAccountingAccess
	}{
		{
			name:        "unknown environment",
			databaseURL: valid,
			environment: "production",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "whitespace cannot disable guard",
			databaseURL: valid,
			environment: " ",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "unknown access",
			databaseURL: valid,
			environment: "stg",
			access:      PymesAccountingAccess("runtime"),
		},
		{
			name:        "wrong scheme",
			databaseURL: strings.Replace(valid, "postgres://", "postgresql://", 1),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "TCP host",
			databaseURL: strings.Replace(
				valid,
				"@/pymes_v3_accounting_stg",
				"@db.example/pymes_v3_accounting_stg",
				1,
			),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "wrong database",
			databaseURL: strings.Replace(
				valid,
				"/pymes_v3_accounting_stg?",
				"/unrelated?",
				1,
			),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "wrong session role",
			databaseURL: strings.Replace(
				valid,
				"pymes_v3_accounting_migrate_stg",
				"pymes_v3_accounting_admin_stg",
				1,
			),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "missing password",
			databaseURL: strings.Replace(valid, ":secret@", "@", 1),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "wrong socket",
			databaseURL: strings.Replace(
				valid,
				"pymes-dev-db",
				"unrelated-db",
				1,
			),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "wrong SSL mode",
			databaseURL: strings.Replace(valid, "sslmode=disable", "sslmode=require", 1),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "wrong effective owner",
			databaseURL: strings.Replace(
				valid,
				"pymes_v3_accounting_owner_stg",
				"unrelated_owner",
				1,
			),
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "extra connection option",
			databaseURL: valid + "&application_name=other",
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name: "duplicate socket",
			databaseURL: valid +
				"&host=/cloudsql/pymes-dev-352318:us-central1:pymes-dev-db",
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
		{
			name:        "fragment",
			databaseURL: valid + "#other",
			environment: "stg",
			access:      PymesAccountingMigrateAccess,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewPymesAccountingCloudSQLGuard(
				test.databaseURL,
				test.environment,
				test.access,
			); err == nil {
				t.Fatal("unexpected target was accepted")
			}
		})
	}
}

func TestPymesAccountingCloudSQLGuardDoesNotLeakInvalidURL(t *testing.T) {
	const secret = "super-secret"
	_, err := NewPymesAccountingCloudSQLGuard(
		"postgres://pymes_v3_accounting_migrate_stg:"+secret+
			"@/pymes_v3_accounting_stg?host=%zz",
		"stg",
		PymesAccountingMigrateAccess,
	)
	if err == nil {
		t.Fatal("invalid URL was accepted")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("database URL secret leaked in error: %v", err)
	}
}

func TestPymesAccountingCloudSQLGuardValidatesAdminRoles(t *testing.T) {
	guard, err := NewPymesAccountingCloudSQLGuard(
		reviewedPymesAccountingURL("prd", "pymes_v3_accounting_admin_prd"),
		"prd",
		PymesAccountingAdminAccess,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.ValidateAdminRoles(
		"pymes_v3_accounting_prd",
		"pymes_v3_accounting_owner_prd",
	); err != nil {
		t.Fatalf("reviewed roles rejected: %v", err)
	}
	if err := guard.ValidateAdminRoles(
		"pymes_v3_accounting_stg",
		"pymes_v3_accounting_owner_prd",
	); err == nil {
		t.Fatal("cross-environment runtime role was accepted")
	} else if !strings.Contains(err.Error(), "ACCOUNTING_DEPLOY_ENV") ||
		strings.Contains(err.Error(), "PYMES_DEPLOY_ENV") {
		t.Fatalf("runtime role error names the wrong environment variable: %v", err)
	}
	if err := guard.ValidateAdminRoles(
		"pymes_v3_accounting_prd",
		"pymes_v3_accounting_owner_stg",
	); err == nil {
		t.Fatal("cross-environment owner role was accepted")
	} else if !strings.Contains(err.Error(), "ACCOUNTING_DEPLOY_ENV") ||
		strings.Contains(err.Error(), "PYMES_DEPLOY_ENV") {
		t.Fatalf("owner role error names the wrong environment variable: %v", err)
	}
}

func TestPymesAccountingCloudSQLGuardVerifiesSessionBeforeDDL(t *testing.T) {
	guard, err := NewPymesAccountingCloudSQLGuard(
		reviewedPymesAccountingURL("stg", "pymes_v3_accounting_migrate_stg"),
		"stg",
		PymesAccountingMigrateAccess,
	)
	if err != nil {
		t.Fatal(err)
	}
	querier := &pymesAccountingIdentityQuerier{
		database:    "pymes_v3_accounting_stg",
		sessionUser: "pymes_v3_accounting_migrate_stg",
		currentUser: "pymes_v3_accounting_owner_stg",
	}
	if err := guard.VerifySession(context.Background(), querier); err != nil {
		t.Fatalf("reviewed session rejected: %v", err)
	}
	if querier.query != "SELECT current_database(), session_user, current_user" {
		t.Fatalf("identity query = %q", querier.query)
	}

	tests := []struct {
		name        string
		database    string
		sessionUser string
		currentUser string
		scanErr     error
	}{
		{
			name:        "wrong database",
			database:    "unrelated",
			sessionUser: querier.sessionUser,
			currentUser: querier.currentUser,
		},
		{
			name:        "wrong session user",
			database:    querier.database,
			sessionUser: "pymes_v3_accounting_admin_stg",
			currentUser: querier.currentUser,
		},
		{
			name:        "wrong current user",
			database:    querier.database,
			sessionUser: querier.sessionUser,
			currentUser: "pymes_v3_accounting_owner_prd",
		},
		{
			name:        "query error",
			database:    querier.database,
			sessionUser: querier.sessionUser,
			currentUser: querier.currentUser,
			scanErr:     errors.New("query failed"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := &pymesAccountingIdentityQuerier{
				database:    test.database,
				sessionUser: test.sessionUser,
				currentUser: test.currentUser,
				scanErr:     test.scanErr,
			}
			if err := guard.VerifySession(context.Background(), candidate); err == nil {
				t.Fatal("unexpected database session was accepted")
			}
		})
	}
}

func reviewedPymesAccountingURL(environment, sessionRole string) string {
	return fmt.Sprintf(
		"postgres://%s:secret@/pymes_v3_accounting_%s"+
			"?host=/cloudsql/pymes-dev-352318:us-central1:pymes-dev-db"+
			"&sslmode=disable&options=-c%%20role%%3Dpymes_v3_accounting_owner_%s",
		sessionRole,
		environment,
		environment,
	)
}

type pymesAccountingIdentityQuerier struct {
	database    string
	sessionUser string
	currentUser string
	scanErr     error
	query       string
}

func (q *pymesAccountingIdentityQuerier) QueryRow(
	_ context.Context,
	sql string,
	_ ...any,
) pgx.Row {
	q.query = sql
	return pymesAccountingIdentityRow{querier: q}
}

type pymesAccountingIdentityRow struct {
	querier *pymesAccountingIdentityQuerier
}

func (r pymesAccountingIdentityRow) Scan(destinations ...any) error {
	if r.querier.scanErr != nil {
		return r.querier.scanErr
	}
	if len(destinations) != 3 {
		return errors.New("expected three scan destinations")
	}
	values := []string{
		r.querier.database,
		r.querier.sessionUser,
		r.querier.currentUser,
	}
	for index, destination := range destinations {
		value, ok := destination.(*string)
		if !ok {
			return errors.New("expected string scan destination")
		}
		*value = values[index]
	}
	return nil
}
