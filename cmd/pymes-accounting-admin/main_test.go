package main

import (
	"strings"
	"testing"
)

func TestRunRequiresSeparateAdminDatabaseAndRuntimeRole(t *testing.T) {
	t.Setenv("ACCOUNTING_ADMIN_DATABASE_URL", "")
	t.Setenv("ACCOUNTING_RUNTIME_ROLE", "")

	err := run()
	if err == nil ||
		!strings.Contains(
			err.Error(),
			"ACCOUNTING_ADMIN_DATABASE_URL and ACCOUNTING_RUNTIME_ROLE are required",
		) {
		t.Fatalf("run() error = %v", err)
	}
}
