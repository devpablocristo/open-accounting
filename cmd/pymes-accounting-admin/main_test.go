package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestRunRequiresSeparateAdminDatabaseAndRuntimeRole(t *testing.T) {
	t.Setenv("ACCOUNTING_ADMIN_DATABASE_URL", "")
	t.Setenv("ACCOUNTING_RUNTIME_ROLE", "")
	t.Setenv("ACCOUNTING_DEPLOY_ENV", "")

	err := run()
	if err == nil ||
		!strings.Contains(
			err.Error(),
			"ACCOUNTING_ADMIN_DATABASE_URL and ACCOUNTING_RUNTIME_ROLE are required",
		) {
		t.Fatalf("run() error = %v", err)
	}
}

func TestRunEnforcesPymesAccountingAdminBoundaryBeforeProvisioning(t *testing.T) {
	tests := []struct {
		name        string
		environment string
		databaseURL string
		runtimeRole string
		ownerRole   string
		want        string
	}{
		{
			name:        "wrong database target",
			environment: "stg",
			databaseURL: strings.Replace(
				reviewedAccountingAdminURL("stg"),
				"/pymes_v3_accounting_stg?",
				"/unrelated?",
				1,
			),
			runtimeRole: "pymes_v3_accounting_stg",
			ownerRole:   "pymes_v3_accounting_owner_stg",
			want:        "validate accounting admin database boundary",
		},
		{
			name:        "cross-environment runtime role",
			environment: "stg",
			databaseURL: reviewedAccountingAdminURL("stg"),
			runtimeRole: "pymes_v3_accounting_prd",
			ownerRole:   "pymes_v3_accounting_owner_stg",
			want:        "validate accounting admin role boundary",
		},
		{
			name:        "cross-environment owner role",
			environment: "prd",
			databaseURL: reviewedAccountingAdminURL("prd"),
			runtimeRole: "pymes_v3_accounting_prd",
			ownerRole:   "pymes_v3_accounting_owner_stg",
			want:        "validate accounting admin role boundary",
		},
		{
			name:        "unknown deployment environment",
			environment: "production",
			databaseURL: reviewedAccountingAdminURL("stg"),
			runtimeRole: "pymes_v3_accounting_stg",
			ownerRole:   "pymes_v3_accounting_owner_stg",
			want:        "deployment environment must be empty, stg, or prd",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("ACCOUNTING_DEPLOY_ENV", test.environment)
			t.Setenv("ACCOUNTING_ADMIN_DATABASE_URL", test.databaseURL)
			t.Setenv("ACCOUNTING_RUNTIME_ROLE", test.runtimeRole)
			t.Setenv("ACCOUNTING_OWNER_ROLE", test.ownerRole)
			t.Setenv(
				"ACCOUNTING_TENANT_SCHEMA_MIGRATION_PATH",
				"/path/that/must/not/be/read-before-the-boundary",
			)

			err := run()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("run() error = %v, want %q", err, test.want)
			}
			if strings.Contains(err.Error(), "read headless tenant schema migration") {
				t.Fatalf("migration file was read before boundary rejection: %v", err)
			}
		})
	}
}

func TestRunKeepsLocalModeAndAcceptsReviewedDeploymentBoundary(t *testing.T) {
	t.Run("local URL remains unguarded", func(t *testing.T) {
		t.Setenv("ACCOUNTING_DEPLOY_ENV", "")
		t.Setenv(
			"ACCOUNTING_ADMIN_DATABASE_URL",
			"postgres://local:secret@127.0.0.1:5432/openaccounting",
		)
		t.Setenv("ACCOUNTING_RUNTIME_ROLE", "local_runtime")
		t.Setenv("ACCOUNTING_OWNER_ROLE", "")
		t.Setenv(
			"ACCOUNTING_TENANT_SCHEMA_MIGRATION_PATH",
			"/missing/local/migration.sql",
		)

		err := run()
		if err == nil || !strings.Contains(
			err.Error(),
			"read headless tenant schema migration",
		) {
			t.Fatalf("local behavior changed: %v", err)
		}
	})

	t.Run("reviewed STG boundary proceeds after validation", func(t *testing.T) {
		t.Setenv("ACCOUNTING_DEPLOY_ENV", "stg")
		t.Setenv("ACCOUNTING_ADMIN_DATABASE_URL", reviewedAccountingAdminURL("stg"))
		t.Setenv("ACCOUNTING_RUNTIME_ROLE", "pymes_v3_accounting_stg")
		t.Setenv("ACCOUNTING_OWNER_ROLE", "pymes_v3_accounting_owner_stg")
		t.Setenv(
			"ACCOUNTING_TENANT_SCHEMA_MIGRATION_PATH",
			"/missing/stg/migration.sql",
		)

		err := run()
		if err == nil || !strings.Contains(
			err.Error(),
			"read headless tenant schema migration",
		) {
			t.Fatalf("reviewed boundary did not proceed to existing behavior: %v", err)
		}
	})
}

func reviewedAccountingAdminURL(environment string) string {
	return fmt.Sprintf(
		"postgres://pymes_v3_accounting_admin_%s:secret@/pymes_v3_accounting_%s"+
			"?host=/cloudsql/pymes-dev-352318:us-central1:pymes-dev-db"+
			"&sslmode=disable&options=-c%%20role%%3Dpymes_v3_accounting_owner_%s",
		environment,
		environment,
		environment,
	)
}
