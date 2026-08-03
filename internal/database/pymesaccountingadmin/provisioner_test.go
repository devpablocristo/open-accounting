package pymesaccountingadmin

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadTenantSchemaMigrationRequiresCurrentIntegrityShape(t *testing.T) {
	required := []string{
		"pymes_reversal_claims",
		"pymes_posting_claims",
		"reversal_reason_hash",
		"pymes_journal_entries_tenant_date_created_idx",
		"pymes_journal_lines_tenant_entry_idx",
	}
	for _, omitted := range required {
		t.Run("missing "+omitted, func(t *testing.T) {
			parts := make([]string, 0, len(required)-1)
			for _, candidate := range required {
				if candidate != omitted {
					parts = append(parts, candidate)
				}
			}
			path := filepath.Join(t.TempDir(), "002.sql")
			if err := os.WriteFile(path, []byte(strings.Join(parts, "\n")), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadTenantSchemaMigration(path); err == nil ||
				!strings.Contains(err.Error(), "incomplete") {
				t.Fatalf("error=%v want incomplete migration", err)
			}
		})
	}
}
