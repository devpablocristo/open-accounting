package pymesaccounting

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type HTTPHandler struct {
	bridge     *Bridge
	authorizer CredentialAuthorizer
	metrics    *HTTPMetrics
}

type sourceRef struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version int    `json:"version"`
	Digest  string `json:"digest"`
}

type accountingEvent struct {
	EventID        string     `json:"event_id"`
	CommandID      string     `json:"command_id"`
	OrganizationID string     `json:"organization_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	RequestID      string     `json:"request_id"`
	CorrelationID  string     `json:"correlation_id"`
	ActorRef       string     `json:"actor_ref"`
	WorkloadRef    string     `json:"workload_ref"`
	TokenID        string     `json:"token_id"`
	SourceVersion  int        `json:"source_version"`
	SnapshotDigest string     `json:"snapshot_digest"`
	Status         string     `json:"status"`
	JournalEntryID string     `json:"journal_entry_id,omitempty"`
	OpenItemIDs    []string   `json:"open_item_ids,omitempty"`
	ApplicationID  string     `json:"application_id,omitempty"`
	Source         *sourceRef `json:"source,omitempty"`
	OccurredAt     time.Time  `json:"occurred_at"`
}

type commandMetadata struct {
	IdempotencyKey string `json:"idempotency_key"`
	CorrelationID  string `json:"correlation_id"`
	SourceVersion  int    `json:"source_version"`
	SnapshotDigest string `json:"snapshot_digest"`
}

func NewHTTPHandler(bridge *Bridge, authorizer CredentialAuthorizer) http.Handler {
	h := &HTTPHandler{
		bridge: bridge, authorizer: authorizer,
		metrics: NewHTTPMetrics(),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", h.ready)
	mux.Handle("GET /metrics", h.metrics)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/posting-commands", h.postingCommand)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/reversals", h.reversal)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/open-item-applications", h.openItemApplication)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/open-item-application-reversals", h.openItemApplicationReversal)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/accounts", h.accounts)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/periods", h.periods)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/periods", h.createPeriod)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/periods/{periodID}/transitions", h.transitionPeriod)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/reports/{report}", h.report)
	return instrumentHTTP(mux, h.metrics)
}

func (h *HTTPHandler) ready(w http.ResponseWriter, r *http.Request) {
	if h.bridge == nil || h.bridge.boundary == nil || h.bridge.boundary.Ping(r.Context()) != nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *HTTPHandler) postingCommand(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		commandMetadata
		CommandID              string     `json:"command_id"`
		OrganizationID         string     `json:"organization_id"`
		Source                 sourceRef  `json:"source"`
		RelatedSource          *sourceRef `json:"related_source"`
		OriginalJournalEntryID string     `json:"original_journal_entry_id"`
		EffectiveAt            time.Time  `json:"effective_at"`
		Description            string     `json:"description"`
		ExchangeRate           string     `json:"exchange_rate"`
		Lines                  []struct {
			AccountCode      string `json:"account_code"`
			Debit            string `json:"debit"`
			Credit           string `json:"credit"`
			Currency         string `json:"currency"`
			FunctionalAmount string `json:"functional_amount"`
			Memo             string `json:"memo"`
			OpenItem         bool   `json:"open_item"`
			PartyRef         string `json:"party_ref"`
		} `json:"lines"`
	}
	if err := decodeJSON(r, &input); err != nil ||
		input.OrganizationID != organizationID ||
		!validCommandMetadata(r, input.commandMetadata, key) ||
		input.SourceVersion != input.Source.Version ||
		input.SnapshotDigest != input.Source.Digest {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, err := payloadDigest(input)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	var replay accountingEvent
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, "posting", key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		if !h.recordReplayAudits(
			w, r, replay, "posting", "journal_entry", replay.JournalEntryID,
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	lines := make([]MoneyLine, 0, len(input.Lines))
	for _, line := range input.Lines {
		lines = append(lines, MoneyLine{
			AccountCode: line.AccountCode, Debit: line.Debit, Credit: line.Credit,
			Currency: line.Currency, FunctionalAmount: line.FunctionalAmount,
			Description: line.Memo, OpenItem: line.OpenItem, PartyRef: line.PartyRef,
		})
	}
	var relatedSource *SourceReference
	if input.RelatedSource != nil {
		relatedSource = &SourceReference{
			Type: input.RelatedSource.Type, ID: input.RelatedSource.ID,
			Version: input.RelatedSource.Version, Digest: input.RelatedSource.Digest,
		}
	}
	result, err := h.bridge.Post(r.Context(), PostingCommand{
		CommandID: input.CommandID, OrganizationID: input.OrganizationID, SourceType: input.Source.Type,
		IdempotencyKey: key, IdempotencyHash: hash,
		SourceID: input.Source.ID, SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		RelatedSource: relatedSource, OriginalJournalEntryID: input.OriginalJournalEntryID,
		EffectiveAt: input.EffectiveAt, Description: input.Description, ExchangeRate: input.ExchangeRate,
		CorrelationID: verifiedIdentity.CorrelationID,
		Audit:         commandAuditMetadata(verifiedIdentity),
		Lines:         lines,
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	requestReplayed := result.Status == "duplicate"
	canonicalAudit, err := h.canonicalMutationAudit(
		r, organizationID, "posting.completed", input.CommandID, verifiedIdentity,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID:   canonicalEventID(organizationID, "posting", key),
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, RequestID: canonicalAudit.RequestID,
		CorrelationID: canonicalAudit.CorrelationID,
		ActorRef:      canonicalAudit.ActorRef, WorkloadRef: canonicalAudit.WorkloadRef,
		TokenID:       canonicalAudit.TokenID,
		SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		Status: "posted", JournalEntryID: result.JournalEntryID, OpenItemIDs: result.OpenItemIDs,
		Source: &input.Source, OccurredAt: canonicalAudit.CreatedAt.UTC(),
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "posting", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	// SaveCommand is first-writer-wins for an equal payload hash. Reload the
	// stored representation so simultaneous retries receive the same event ID
	// and timestamps, not merely the same journal entry.
	// With the production boundary this reloads the first-writer result. A
	// bridge without a boundary exists only in isolated unit tests and leaves
	// event unchanged.
	if _, err := h.bridge.ReplayCommand(r.Context(), organizationID, "posting", key, hash, &event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	action, outcome := "posting.completed", "succeeded"
	if requestReplayed {
		status = http.StatusOK
		action, outcome = "posting.replayed", "replayed"
	}
	if !h.recordAudit(w, r, event, action, "journal_entry", event.JournalEntryID, outcome) {
		return
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) reversal(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		commandMetadata
		CommandID              string    `json:"command_id"`
		OrganizationID         string    `json:"organization_id"`
		OriginalJournalEntryID string    `json:"original_journal_entry_id"`
		EffectiveAt            time.Time `json:"effective_at"`
		Reason                 string    `json:"reason"`
	}
	if err := decodeJSON(r, &input); err != nil ||
		input.OrganizationID != organizationID ||
		!validCommandMetadata(r, input.commandMetadata, key) {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, _ := payloadDigest(input)
	var replay accountingEvent
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, "reversal", key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		if !h.recordReplayAudits(
			w, r, replay, "reversal", "journal_entry", replay.JournalEntryID,
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	result, err := h.bridge.Reverse(r.Context(), ReversalCommand{
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, IdempotencyHash: hash,
		SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		OriginalJournalEntryID: input.OriginalJournalEntryID, EffectiveAt: input.EffectiveAt,
		Reason: input.Reason, CorrelationID: verifiedIdentity.CorrelationID,
		Audit: commandAuditMetadata(verifiedIdentity),
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	requestReplayed := result.Status == "duplicate"
	canonicalAudit, err := h.canonicalMutationAudit(
		r, organizationID, "reversal.completed", input.CommandID, verifiedIdentity,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID:   canonicalEventID(organizationID, "reversal", key),
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, RequestID: canonicalAudit.RequestID,
		CorrelationID: canonicalAudit.CorrelationID,
		ActorRef:      canonicalAudit.ActorRef, WorkloadRef: canonicalAudit.WorkloadRef,
		TokenID:       canonicalAudit.TokenID,
		SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		Status: "reversed", JournalEntryID: result.JournalEntryID, OpenItemIDs: result.OpenItemIDs,
		OccurredAt: canonicalAudit.CreatedAt.UTC(),
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "reversal", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	if _, err := h.bridge.ReplayCommand(r.Context(), organizationID, "reversal", key, hash, &event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	action, outcome := "reversal.completed", "succeeded"
	if requestReplayed {
		status = http.StatusOK
		action, outcome = "reversal.replayed", "replayed"
	}
	if !h.recordAudit(w, r, event, action, "journal_entry", event.JournalEntryID, outcome) {
		return
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) openItemApplication(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		commandMetadata
		CommandID        string `json:"command_id"`
		OrganizationID   string `json:"organization_id"`
		DebitOpenItemID  string `json:"debit_open_item_id"`
		CreditOpenItemID string `json:"credit_open_item_id"`
		Amount           struct {
			Amount   string `json:"amount"`
			Currency string `json:"currency"`
		} `json:"amount"`
		AppliedAt time.Time `json:"applied_at"`
	}
	if err := decodeJSON(r, &input); err != nil ||
		input.OrganizationID != organizationID ||
		!validCommandMetadata(r, input.commandMetadata, key) {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, _ := payloadDigest(input)
	var replay accountingEvent
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, "open_item_application", key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		if !h.recordReplayAudits(
			w, r, replay, "open_item_application", "application", replay.ApplicationID,
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	result, replayed, err := h.bridge.ApplyOpenItemsIdempotent(r.Context(), ApplicationCommand{
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, IdempotencyHash: hash, SourceVersion: input.SourceVersion,
		SnapshotDigest:  input.SnapshotDigest,
		DebitOpenItemID: input.DebitOpenItemID, CreditOpenItemID: input.CreditOpenItemID,
		Amount: input.Amount.Amount, Currency: input.Amount.Currency, AppliedAt: input.AppliedAt,
		CorrelationID: verifiedIdentity.CorrelationID,
		Audit:         commandAuditMetadata(verifiedIdentity),
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	canonicalAudit, err := h.canonicalMutationAudit(
		r, organizationID, "open_item_application.completed", input.CommandID,
		verifiedIdentity,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID:   canonicalEventID(organizationID, "open_item_application", key),
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, RequestID: canonicalAudit.RequestID,
		CorrelationID: canonicalAudit.CorrelationID,
		ActorRef:      canonicalAudit.ActorRef, WorkloadRef: canonicalAudit.WorkloadRef,
		TokenID:       canonicalAudit.TokenID,
		SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		Status: "applied", ApplicationID: result.ID, OccurredAt: canonicalAudit.CreatedAt.UTC(),
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "open_item_application", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	if _, err := h.bridge.ReplayCommand(r.Context(), organizationID, "open_item_application", key, hash, &event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	action, outcome := "open_item_application.completed", "succeeded"
	if replayed {
		status = http.StatusOK
		action, outcome = "open_item_application.replayed", "replayed"
	}
	if !h.recordAudit(w, r, event, action, "application", event.ApplicationID, outcome) {
		return
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) openItemApplicationReversal(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		commandMetadata
		CommandID      string    `json:"command_id"`
		OrganizationID string    `json:"organization_id"`
		ApplicationID  string    `json:"application_id"`
		ReversedAt     time.Time `json:"reversed_at"`
		Reason         string    `json:"reason"`
	}
	if err := decodeJSON(r, &input); err != nil ||
		input.OrganizationID != organizationID ||
		!validCommandMetadata(r, input.commandMetadata, key) {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, _ := payloadDigest(input)
	var replay accountingEvent
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, "open_item_application_reversal", key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		if !h.recordReplayAudits(
			w,
			r,
			replay,
			"open_item_application_reversal",
			"application",
			replay.ApplicationID,
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	result, replayed, err := h.bridge.ReverseOpenItemApplicationIdempotent(r.Context(), ApplicationReversalCommand{
		CommandID: input.CommandID, OrganizationID: organizationID, ApplicationID: input.ApplicationID,
		IdempotencyKey: key, IdempotencyHash: hash, SourceVersion: input.SourceVersion,
		SnapshotDigest: input.SnapshotDigest,
		ReversedAt:     input.ReversedAt, Reason: input.Reason,
		CorrelationID: verifiedIdentity.CorrelationID,
		Audit:         commandAuditMetadata(verifiedIdentity),
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	canonicalAudit, err := h.canonicalMutationAudit(
		r, organizationID, "open_item_application_reversal.completed",
		input.CommandID, verifiedIdentity,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID:   canonicalEventID(organizationID, "open_item_application_reversal", key),
		CommandID: input.CommandID, OrganizationID: organizationID,
		IdempotencyKey: key, RequestID: canonicalAudit.RequestID,
		CorrelationID: canonicalAudit.CorrelationID,
		ActorRef:      canonicalAudit.ActorRef, WorkloadRef: canonicalAudit.WorkloadRef,
		TokenID:       canonicalAudit.TokenID,
		SourceVersion: input.SourceVersion, SnapshotDigest: input.SnapshotDigest,
		Status: "reversed", ApplicationID: result.ID, OccurredAt: canonicalAudit.CreatedAt.UTC(),
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "open_item_application_reversal", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	if _, err := h.bridge.ReplayCommand(r.Context(), organizationID, "open_item_application_reversal", key, hash, &event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	action, outcome := "open_item_application_reversal.completed", "succeeded"
	if replayed {
		status = http.StatusOK
		action, outcome = "open_item_application_reversal.replayed", "replayed"
	}
	if !h.recordAudit(w, r, event, action, "application", event.ApplicationID, outcome) {
		return
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) accounts(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	accounts, err := h.bridge.ListAccounts(r.Context(), organizationID)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, accounts)
}

func (h *HTTPHandler) periods(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	periods, err := h.bridge.ListPeriods(r.Context(), organizationID)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, periods)
}

func (h *HTTPHandler) createPeriod(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		StartsOn string `json:"starts_on"`
		EndsOn   string `json:"ends_on"`
	}
	if err := decodeJSON(r, &input); err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, _ := payloadDigest(input)
	var replay Period
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, "create_period", key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		event := accountingEvent{
			CommandID:      boundaryCommandID(organizationID, "create_period", key),
			OrganizationID: organizationID,
		}
		if !h.recordAudit(
			w, r, event, "period.create.replayed", "period", replay.ID, "replayed",
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	start, startErr := time.Parse("2006-01-02", input.StartsOn)
	end, endErr := time.Parse("2006-01-02", input.EndsOn)
	if startErr != nil || endErr != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	period, replayed, err := h.bridge.CreatePeriodIdempotent(
		r.Context(),
		BoundaryCommandMetadata{
			OrganizationID: organizationID,
			CommandID: boundaryCommandID(
				organizationID,
				"create_period",
				key,
			),
			IdempotencyKey: key,
			PayloadHash:    hash,
			Audit:          commandAuditMetadata(verifiedIdentity),
		},
		start,
		end,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		status = http.StatusOK
		event := accountingEvent{
			CommandID:      boundaryCommandID(organizationID, "create_period", key),
			OrganizationID: organizationID,
		}
		if !h.recordAudit(
			w, r, event, "period.create.replayed", "period", period.ID, "replayed",
		) {
			return
		}
	}
	writeJSON(w, status, period)
}

func (h *HTTPHandler) transitionPeriod(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	verifiedIdentity := requestIdentity(r)
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		TargetStatus string `json:"target_status"`
	}
	if err := decodeJSON(r, &input); err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, _ := payloadDigest(input)
	operation := "transition_period:" + r.PathValue("periodID")
	var replay Period
	found, err := h.bridge.ReplayCommand(r.Context(), organizationID, operation, key, hash, &replay)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if found {
		event := accountingEvent{
			CommandID:      boundaryCommandID(organizationID, operation, key),
			OrganizationID: organizationID,
		}
		if !h.recordAudit(
			w, r, event, "period.transition.replayed", "period", replay.ID, "replayed",
		) {
			return
		}
		writeJSON(w, http.StatusOK, replay)
		return
	}
	period, replayed, err := h.bridge.TransitionPeriodIdempotent(
		r.Context(),
		BoundaryCommandMetadata{
			OrganizationID: organizationID,
			CommandID: boundaryCommandID(
				organizationID,
				operation,
				key,
			),
			IdempotencyKey: key,
			PayloadHash:    hash,
			Audit:          commandAuditMetadata(verifiedIdentity),
		},
		r.PathValue("periodID"),
		input.TargetStatus,
	)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if replayed {
		event := accountingEvent{
			CommandID:      boundaryCommandID(organizationID, operation, key),
			OrganizationID: organizationID,
		}
		if !h.recordAudit(
			w, r, event, "period.transition.replayed", "period", period.ID, "replayed",
		) {
			return
		}
	}
	writeJSON(w, http.StatusOK, period)
}

func (h *HTTPHandler) report(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	asOf, err := time.Parse("2006-01-02", r.URL.Query().Get("as_of"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	report := r.PathValue("report")
	query := r.URL.Query()
	options := GeneralLedgerPageOptions{}
	if report == "general_ledger" {
		options.Limit = defaultGeneralLedgerPageSize
		if query.Has("limit") {
			rawLimit := strings.TrimSpace(query.Get("limit"))
			limit, parseErr := strconv.Atoi(rawLimit)
			if parseErr != nil || limit < 1 || limit > maxGeneralLedgerPageSize {
				writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
				return
			}
			options.Limit = limit
		}
		if query.Has("cursor") {
			options.Cursor = strings.TrimSpace(query.Get("cursor"))
			if options.Cursor == "" || len(options.Cursor) > 2048 {
				writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
				return
			}
		}
	} else if query.Has("limit") || query.Has("cursor") {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	var result any
	if report == "general_ledger" {
		result, err = h.bridge.GeneralLedgerReport(r.Context(), organizationID, asOf, options)
	} else {
		result, err = h.bridge.Report(r.Context(), organizationID, report, asOf)
	}
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *HTTPHandler) recordAudit(
	w http.ResponseWriter,
	r *http.Request,
	event accountingEvent,
	action string,
	resourceType string,
	resourceID string,
	outcome string,
) bool {
	if h.bridge == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return false
	}
	verifiedIdentity := requestIdentity(r)
	if err := h.bridge.RecordAudit(r.Context(), AuditRecord{
		ID: uuid.NewString(), OrganizationID: event.OrganizationID,
		Action: action, CommandID: event.CommandID,
		ResourceType: resourceType, ResourceID: resourceID,
		ActorRef:    verifiedIdentity.EffectiveActorRef(),
		WorkloadRef: verifiedIdentity.Subject, RequestID: verifiedIdentity.RequestID,
		CorrelationID: verifiedIdentity.CorrelationID, TokenID: verifiedIdentity.TokenID,
		Outcome: outcome, CreatedAt: time.Now().UTC(),
	}); err != nil {
		writeBridgeError(w, err)
		return false
	}
	return true
}

func (h *HTTPHandler) canonicalMutationAudit(
	r *http.Request,
	organizationID string,
	action string,
	commandID string,
	fallback InternalIdentity,
) (AuditRecord, error) {
	if h.bridge == nil {
		return AuditRecord{}, ErrServiceUnavailable
	}
	record, found, err := h.bridge.LoadAudit(
		r.Context(), organizationID, action, commandID,
	)
	if err != nil {
		return AuditRecord{}, err
	}
	if found {
		return record, nil
	}
	return AuditRecord{
		OrganizationID: organizationID, Action: action, CommandID: commandID,
		ActorRef: fallback.EffectiveActorRef(), WorkloadRef: fallback.Subject,
		RequestID: fallback.RequestID, CorrelationID: fallback.CorrelationID,
		TokenID: fallback.TokenID, Outcome: "succeeded", CreatedAt: time.Now().UTC(),
	}, nil
}

func canonicalEventID(organizationID string, operation string, key string) string {
	return uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("pymes-v3:accounting-event:"+organizationID+":"+operation+":"+key),
	).String()
}

func (h *HTTPHandler) recordReplayAudits(
	w http.ResponseWriter,
	r *http.Request,
	event accountingEvent,
	actionPrefix string,
	resourceType string,
	resourceID string,
) bool {
	return h.recordAudit(
		w,
		r,
		event,
		actionPrefix+".replayed",
		resourceType,
		resourceID,
		"replayed",
	)
}

func (h *HTTPHandler) authorize(w http.ResponseWriter, r *http.Request) (string, bool) {
	if h.authorizer == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return "", false
	}
	organizationID := r.PathValue("organizationID")
	authorization := r.Header.Get("Authorization")
	identity, err := h.authorizer.AuthorizeCredential(
		r.Context(), authorization, "accounting", organizationID,
	)
	if err != nil ||
		identity.OrganizationID != organizationID ||
		strings.TrimSpace(identity.Subject) == "" ||
		strings.TrimSpace(identity.RequestID) == "" ||
		strings.TrimSpace(identity.CorrelationID) == "" ||
		strings.TrimSpace(identity.TokenID) == "" {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE")
		return "", false
	}
	correlationID := strings.TrimSpace(r.Header.Get("X-Correlation-ID"))
	if correlationID == "" || correlationID != identity.CorrelationID {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE")
		return "", false
	}
	if requestID := strings.TrimSpace(r.Header.Get("X-Request-ID")); requestID != "" &&
		requestID != identity.RequestID {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE")
		return "", false
	}
	w.Header().Set("X-Correlation-ID", identity.CorrelationID)
	*r = *r.WithContext(context.WithValue(r.Context(), identityContextKey{}, identity))
	return organizationID, true
}

type identityContextKey struct{}

func requestIdentity(r *http.Request) InternalIdentity {
	identity, _ := r.Context().Value(identityContextKey{}).(InternalIdentity)
	return identity
}

func commandAuditMetadata(identity InternalIdentity) AuditMetadata {
	return AuditMetadata{
		ActorRef: identity.EffectiveActorRef(), WorkloadRef: identity.Subject,
		RequestID: identity.RequestID, CorrelationID: identity.CorrelationID,
		TokenID: identity.TokenID,
	}
}

func boundaryCommandID(organizationID string, operation string, key string) string {
	return uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("pymes-v3:accounting-boundary:"+organizationID+":"+operation+":"+key),
	).String()
}

func requireIdempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) < 16 || len(key) > 128 {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return "", false
	}
	return key, true
}

func validCommandMetadata(r *http.Request, metadata commandMetadata, headerKey string) bool {
	correlationID := strings.TrimSpace(metadata.CorrelationID)
	headerCorrelationID := strings.TrimSpace(r.Header.Get("X-Correlation-ID"))
	return strings.TrimSpace(metadata.IdempotencyKey) == headerKey &&
		correlationID != "" &&
		headerCorrelationID == correlationID &&
		metadata.SourceVersion > 0 &&
		validPostingDigest(metadata.SnapshotDigest, true)
}

func payloadDigest(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func decodeJSON(r *http.Request, target any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func writeBridgeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrServiceUnavailable):
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	case errors.Is(err, ErrOrganizationNotProvisioned):
		writeError(w, http.StatusConflict, "ORG_NOT_PROVISIONED")
	case errors.Is(err, ErrPeriodLocked):
		writeError(w, http.StatusUnprocessableEntity, "PERIOD_LOCKED")
	case errors.Is(err, ErrAccountInactive):
		writeError(w, http.StatusUnprocessableEntity, "ACCOUNT_INACTIVE")
	case errors.Is(err, ErrUnbalancedPosting):
		writeError(w, http.StatusUnprocessableEntity, "UNBALANCED_POSTING")
	case errors.Is(err, ErrIdempotencyKeyReused):
		writeError(w, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED")
	case errors.Is(err, ErrPeriodOverlap):
		writeError(w, http.StatusUnprocessableEntity, "PERIOD_OVERLAP")
	case errors.Is(err, ErrOpenItemNotFound):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_NOT_FOUND")
	case errors.Is(err, ErrOpenItemCurrency):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_CURRENCY_MISMATCH")
	case errors.Is(err, ErrOpenItemAmountExceeded):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_AMOUNT_EXCEEDED")
	case errors.Is(err, ErrOpenItemParty):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_PARTY_MISMATCH")
	case errors.Is(err, ErrOpenItemAccount):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_ACCOUNT_MISMATCH")
	case errors.Is(err, ErrOpenItemApplicationActive):
		writeError(w, http.StatusUnprocessableEntity, "OPEN_ITEM_APPLICATION_ACTIVE")
	case strings.Contains(err.Error(), "VALIDATION_ERROR"):
		writeError(w, http.StatusUnprocessableEntity, "VALIDATION_ERROR")
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code string) {
	correlationID := w.Header().Get("X-Correlation-ID")
	if correlationID == "" {
		correlationID = "unavailable"
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"code": code, "title": code, "correlation_id": correlationID,
	})
}
