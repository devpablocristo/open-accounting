//go:build integration

package pymesaccounting_test

import (
	"errors"
	"testing"
	"time"

	pymesaccounting "github.com/HMB-research/open-accounting/internal/pymesaccounting"
	"github.com/google/uuid"
)

func TestFinalInvariantAuditConflictIsExactAndReplayAttemptsRemainDistinct(t *testing.T) {
	fixture := newAtomicPostingFixture(t)
	bridge := restrictedRuntimeBridge(t, fixture)
	now := time.Now().UTC().Truncate(time.Microsecond)
	completed := pymesaccounting.AuditRecord{
		ID:             uuid.NewString(),
		OrganizationID: fixture.orgID,
		Action:         "final_invariant.completed",
		CommandID:      uuid.NewString(),
		ResourceType:   "journal_entry",
		ResourceID:     uuid.NewString(),
		ActorRef:       "actor:final-audit",
		WorkloadRef:    "worker:final-audit",
		RequestID:      "request:final-audit",
		CorrelationID:  "correlation:final-audit",
		TokenID:        "token:final-audit",
		Outcome:        "succeeded",
		CreatedAt:      now,
	}
	if err := bridge.RecordAudit(fixture.ctx, completed); err != nil {
		t.Fatal(err)
	}
	exactReplay := completed
	exactReplay.ID = uuid.NewString()
	exactReplay.CreatedAt = now.Add(time.Second)
	if err := bridge.RecordAudit(fixture.ctx, exactReplay); err != nil {
		t.Fatalf("exact completed audit replay: %v", err)
	}

	conflicts := []struct {
		name   string
		mutate func(*pymesaccounting.AuditRecord)
	}{
		{
			name: "resource type",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.ResourceType = "application"
			},
		},
		{
			name: "resource id",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.ResourceID = uuid.NewString()
			},
		},
		{
			name: "actor",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.ActorRef = "actor:different"
			},
		},
		{
			name: "workload",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.WorkloadRef = "worker:different"
			},
		},
		{
			name: "request",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.RequestID = "request:different"
			},
		},
		{
			name: "correlation",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.CorrelationID = "correlation:different"
			},
		},
		{
			name: "token",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.TokenID = "token:different"
			},
		},
		{
			name: "outcome",
			mutate: func(record *pymesaccounting.AuditRecord) {
				record.Outcome = "rejected"
			},
		},
	}
	for _, testCase := range conflicts {
		testCase := testCase
		t.Run("completed conflict "+testCase.name, func(t *testing.T) {
			changed := completed
			changed.ID = uuid.NewString()
			changed.CreatedAt = now.Add(2 * time.Second)
			testCase.mutate(&changed)
			if err := bridge.RecordAudit(fixture.ctx, changed); !errors.Is(
				err,
				pymesaccounting.ErrIdempotencyKeyReused,
			) {
				t.Fatalf("audit conflict error=%v", err)
			}
		})
	}

	replayAttempt := pymesaccounting.AuditRecord{
		ID:             uuid.NewString(),
		OrganizationID: fixture.orgID,
		Action:         "posting.replayed",
		CommandID:      uuid.NewString(),
		ResourceType:   "journal_entry",
		ResourceID:     uuid.NewString(),
		ActorRef:       "actor:replay-audit",
		WorkloadRef:    "worker:replay-audit",
		RequestID:      "request:replay-attempt-a",
		CorrelationID:  "correlation:replay-attempt-a",
		TokenID:        "token:replay-attempt-a",
		Outcome:        "replayed",
		CreatedAt:      now,
	}
	if err := bridge.RecordAudit(fixture.ctx, replayAttempt); err != nil {
		t.Fatal(err)
	}
	exactAttemptReplay := replayAttempt
	exactAttemptReplay.ID = uuid.NewString()
	exactAttemptReplay.CreatedAt = now.Add(time.Second)
	if err := bridge.RecordAudit(fixture.ctx, exactAttemptReplay); err != nil {
		t.Fatalf("exact replay-attempt audit: %v", err)
	}

	secondAttempt := replayAttempt
	secondAttempt.ID = uuid.NewString()
	secondAttempt.RequestID = "request:replay-attempt-b"
	secondAttempt.CorrelationID = "correlation:replay-attempt-b"
	secondAttempt.TokenID = "token:replay-attempt-b"
	secondAttempt.CreatedAt = now.Add(2 * time.Second)
	if err := bridge.RecordAudit(fixture.ctx, secondAttempt); err != nil {
		t.Fatalf("distinct replay attempt: %v", err)
	}

	changedAttempt := secondAttempt
	changedAttempt.ID = uuid.NewString()
	changedAttempt.ResourceID = uuid.NewString()
	changedAttempt.CreatedAt = now.Add(3 * time.Second)
	if err := bridge.RecordAudit(fixture.ctx, changedAttempt); !errors.Is(
		err,
		pymesaccounting.ErrIdempotencyKeyReused,
	) {
		t.Fatalf("changed replay-attempt audit error=%v", err)
	}

	var completedCount, replayAttemptCount, distinctRequests, distinctTokens int
	if err := fixture.pool.QueryRow(fixture.ctx, `
		SELECT
			count(*) FILTER (
				WHERE action=$2 AND command_id=$3
			),
			count(*) FILTER (
				WHERE action=$4 AND command_id=$5
			),
			count(DISTINCT request_id) FILTER (
				WHERE action=$4 AND command_id=$5
			),
			count(DISTINCT token_id) FILTER (
				WHERE action=$4 AND command_id=$5
			)
		FROM public.pymes_accounting_audit_events
		WHERE organization_id=$1`,
		fixture.orgID,
		completed.Action,
		completed.CommandID,
		replayAttempt.Action,
		replayAttempt.CommandID,
	).Scan(
		&completedCount,
		&replayAttemptCount,
		&distinctRequests,
		&distinctTokens,
	); err != nil {
		t.Fatal(err)
	}
	if completedCount != 1 || replayAttemptCount != 2 ||
		distinctRequests != 2 || distinctTokens != 2 {
		t.Fatalf(
			"completed=%d replay_attempts=%d requests=%d tokens=%d",
			completedCount,
			replayAttemptCount,
			distinctRequests,
			distinctTokens,
		)
	}
}
