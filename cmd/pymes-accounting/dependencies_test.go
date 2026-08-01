package main

import (
	"os/exec"
	"strings"
	"testing"
)

func TestHeadlessBinariesExcludeLegacyDependencies(t *testing.T) {
	t.Parallel()

	const module = "github.com/HMB-research/open-accounting"
	forbiddenExact := map[string]struct{}{
		module + "/internal/accounting": {},
		module + "/internal/database":   {},
		module + "/internal/documents":  {},
		module + "/internal/email":      {},
		module + "/internal/models":     {},
		module + "/internal/workspace":  {},
		"github.com/lib/pq":             {},
	}
	forbiddenPrefixes := []string{
		module + "/internal/documents/",
		module + "/internal/email/",
		module + "/internal/workspace/",
		"gorm.io/",
		"github.com/wneessen/go-mail",
	}

	for _, target := range []string{".", "../pymes-accounting-admin"} {
		target := target
		t.Run(target, func(t *testing.T) {
			output, err := exec.Command(
				"go",
				"list",
				"-deps",
				"-f",
				"{{.ImportPath}}",
				target,
			).CombinedOutput()
			if err != nil {
				t.Fatalf("go list dependencies: %v\n%s", err, output)
			}
			for _, dependency := range strings.Fields(string(output)) {
				if target == "." &&
					dependency == module+"/internal/database/pymesaccountingadmin" {
					t.Errorf(
						"runtime target imports privileged admin adapter %s",
						dependency,
					)
					continue
				}
				if target == "../pymes-accounting-admin" &&
					dependency == module+"/internal/pymesaccounting" {
					t.Errorf(
						"admin target imports the runtime application package %s",
						dependency,
					)
					continue
				}
				if _, forbidden := forbiddenExact[dependency]; forbidden {
					t.Errorf("headless target %s imports forbidden dependency %s", target, dependency)
					continue
				}
				for _, prefix := range forbiddenPrefixes {
					if strings.HasPrefix(dependency, prefix) {
						t.Errorf(
							"headless target %s imports forbidden dependency %s",
							target,
							dependency,
						)
					}
				}
			}
		})
	}
}
