#!/bin/sh
set -eu

profile="${1:-coverage.out}"
exclude_prefixes="${BACKEND_COVERAGE_EXCLUDE_PREFIXES:-}"

if [ ! -f "$profile" ]; then
	echo "coverage profile not found: $profile" >&2
	exit 1
fi

awk -v exclude_prefixes="$exclude_prefixes" '
	BEGIN {
		exclude_count = split(exclude_prefixes, exclude, /[[:space:]]+/)
	}
	NR == 1 {
		next
	}
	{
		for (i = 1; i <= exclude_count; i++) {
			if (exclude[i] != "" && index($1, exclude[i]) == 1) {
				excluded += $2
				next
			}
		}
		statements += $2
		if ($3 > 0) {
			covered += $2
		}
	}
	END {
		if (statements == 0) {
			print "coverage profile has no statements" > "/dev/stderr"
			exit 1
		}
		missed = statements - covered
		printf("backend coverage: statements=%d missed=%d covered=%d excluded=%d coverage=%.4f%%\n", statements, missed, covered, excluded, covered * 100 / statements)
		if (missed != 0) {
			exit 1
		}
	}
' "$profile"
