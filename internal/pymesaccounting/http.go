package pymesaccounting

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Authorizer is implemented by the private JWT verifier. The verified
// organization must match the path before a command reaches accounting.
type Authorizer interface {
	Authorize(context.Context, string, string, string) error
}

type Provisioner interface {
	Provision(context.Context, string, string) error
}

type HTTPHandler struct {
	bridge     *Bridge
	authorizer Authorizer
	provision  Provisioner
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
	Status         string     `json:"status"`
	JournalEntryID string     `json:"journal_entry_id,omitempty"`
	OpenItemIDs    []string   `json:"open_item_ids,omitempty"`
	ApplicationID  string     `json:"application_id,omitempty"`
	Source         *sourceRef `json:"source,omitempty"`
	OccurredAt     time.Time  `json:"occurred_at"`
	CorrelationID  string     `json:"correlation_id,omitempty"`
}

func NewHTTPHandler(bridge *Bridge, authorizer Authorizer, provisioner Provisioner) http.Handler {
	h := &HTTPHandler{bridge: bridge, authorizer: authorizer, provision: provisioner}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", h.ready)
	mux.HandleFunc("PUT /internal/v1/organizations/{organizationID}", h.provisionOrganization)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/posting-commands", h.postingCommand)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/reversals", h.reversal)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/open-item-applications", h.openItemApplication)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/open-item-application-reversals", h.openItemApplicationReversal)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/accounts", h.accounts)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/periods", h.periods)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/periods", h.createPeriod)
	mux.HandleFunc("POST /internal/v1/organizations/{organizationID}/periods/{periodID}/transitions", h.transitionPeriod)
	mux.HandleFunc("GET /internal/v1/organizations/{organizationID}/reports/{report}", h.report)
	return mux
}

func (h *HTTPHandler) ready(w http.ResponseWriter, r *http.Request) {
	if h.bridge == nil || h.bridge.boundary == nil || h.bridge.boundary.Ping(r.Context()) != nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *HTTPHandler) provisionOrganization(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		OrganizationID string `json:"organization_id"`
		DisplayName    string `json:"display_name"`
	}
	if err := decodeJSON(r, &input); err != nil || input.OrganizationID != organizationID || strings.TrimSpace(input.DisplayName) == "" {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	hash, err := payloadDigest(input)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	var replay map[string]string
	if h.bridge != nil {
		found, replayErr := h.bridge.ReplayCommand(r.Context(), organizationID, "provision", key, hash, &replay)
		if replayErr != nil {
			writeBridgeError(w, replayErr)
			return
		}
		if found {
			writeJSON(w, http.StatusOK, replay)
			return
		}
	}
	if h.provision == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}
	if err := h.provision.Provision(r.Context(), organizationID, input.DisplayName); err != nil {
		writeBridgeError(w, err)
		return
	}
	result := map[string]string{"organization_id": organizationID, "status": "ready"}
	if h.bridge != nil {
		if err := h.bridge.RecordCommand(r.Context(), organizationID, "provision", key, hash, result); err != nil {
			writeBridgeError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusCreated, result)
}

func (h *HTTPHandler) postingCommand(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		CommandID      string    `json:"command_id"`
		OrganizationID string    `json:"organization_id"`
		Source         sourceRef `json:"source"`
		EffectiveAt    time.Time `json:"effective_at"`
		Description    string    `json:"description"`
		Lines          []struct {
			AccountCode string `json:"account_code"`
			Debit       string `json:"debit"`
			Credit      string `json:"credit"`
			Currency    string `json:"currency"`
			Memo        string `json:"memo"`
			OpenItem    bool   `json:"open_item"`
			PartyRef    string `json:"party_ref"`
		} `json:"lines"`
	}
	if err := decodeJSON(r, &input); err != nil || input.OrganizationID != organizationID {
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	lines := make([]MoneyLine, 0, len(input.Lines))
	for _, line := range input.Lines {
		lines = append(lines, MoneyLine{
			AccountCode: line.AccountCode, Debit: line.Debit, Credit: line.Credit,
			Currency: line.Currency, Description: line.Memo, OpenItem: line.OpenItem, PartyRef: line.PartyRef,
		})
	}
	correlationID := requestCorrelationID(r)
	result, err := h.bridge.Post(r.Context(), PostingCommand{
		CommandID: input.CommandID, OrganizationID: input.OrganizationID, SourceType: input.Source.Type,
		SourceID: input.Source.ID, SourceVersion: input.Source.Version, SnapshotDigest: input.Source.Digest,
		EffectiveAt: input.EffectiveAt, Description: input.Description, CorrelationID: correlationID, Lines: lines,
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID: uuid.NewString(), CommandID: input.CommandID, OrganizationID: organizationID,
		Status: result.Status, JournalEntryID: result.JournalEntryID, OpenItemIDs: result.OpenItemIDs,
		Source: &input.Source, OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "posting", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	if result.Status == "duplicate" {
		status = http.StatusOK
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) reversal(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		CommandID              string    `json:"command_id"`
		OriginalJournalEntryID string    `json:"original_journal_entry_id"`
		EffectiveAt            time.Time `json:"effective_at"`
		Reason                 string    `json:"reason"`
	}
	if err := decodeJSON(r, &input); err != nil {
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	correlationID := requestCorrelationID(r)
	result, err := h.bridge.Reverse(r.Context(), ReversalCommand{
		CommandID: input.CommandID, OrganizationID: organizationID,
		OriginalJournalEntryID: input.OriginalJournalEntryID, EffectiveAt: input.EffectiveAt,
		Reason: input.Reason, CorrelationID: correlationID,
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID: uuid.NewString(), CommandID: input.CommandID, OrganizationID: organizationID,
		Status: result.Status, JournalEntryID: result.JournalEntryID, OpenItemIDs: result.OpenItemIDs,
		OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "reversal", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	status := http.StatusCreated
	if result.Status == "duplicate" {
		status = http.StatusOK
	}
	writeJSON(w, status, event)
}

func (h *HTTPHandler) openItemApplication(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		CommandID        string `json:"command_id"`
		DebitOpenItemID  string `json:"debit_open_item_id"`
		CreditOpenItemID string `json:"credit_open_item_id"`
		Amount           struct {
			Amount   string `json:"amount"`
			Currency string `json:"currency"`
		} `json:"amount"`
		AppliedAt time.Time `json:"applied_at"`
	}
	if err := decodeJSON(r, &input); err != nil {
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	correlationID := requestCorrelationID(r)
	result, err := h.bridge.ApplyOpenItems(r.Context(), ApplicationCommand{
		CommandID: input.CommandID, OrganizationID: organizationID,
		DebitOpenItemID: input.DebitOpenItemID, CreditOpenItemID: input.CreditOpenItemID,
		Amount: input.Amount.Amount, Currency: input.Amount.Currency, AppliedAt: input.AppliedAt,
		CorrelationID: correlationID,
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID: uuid.NewString(), CommandID: input.CommandID, OrganizationID: organizationID,
		Status: "applied", ApplicationID: result.ID, OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "open_item_application", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, event)
}

func (h *HTTPHandler) openItemApplicationReversal(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
	key, ok := requireIdempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		CommandID     string    `json:"command_id"`
		ApplicationID string    `json:"application_id"`
		ReversedAt    time.Time `json:"reversed_at"`
		Reason        string    `json:"reason"`
	}
	if err := decodeJSON(r, &input); err != nil {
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	correlationID := requestCorrelationID(r)
	result, err := h.bridge.ReverseOpenItemApplication(r.Context(), ApplicationReversalCommand{
		CommandID: input.CommandID, OrganizationID: organizationID, ApplicationID: input.ApplicationID,
		ReversedAt: input.ReversedAt, Reason: input.Reason, CorrelationID: correlationID,
	})
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	event := accountingEvent{
		EventID: uuid.NewString(), CommandID: input.CommandID, OrganizationID: organizationID,
		Status: "reversed", ApplicationID: result.ID, OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "open_item_application_reversal", key, hash, event); err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, event)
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	start, startErr := time.Parse("2006-01-02", input.StartsOn)
	end, endErr := time.Parse("2006-01-02", input.EndsOn)
	if startErr != nil || endErr != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	period, err := h.bridge.CreatePeriod(r.Context(), organizationID, start, end)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, "create_period", key, hash, period); err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, period)
}

func (h *HTTPHandler) transitionPeriod(w http.ResponseWriter, r *http.Request) {
	organizationID, ok := h.authorize(w, r)
	if !ok {
		return
	}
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
		writeJSON(w, http.StatusOK, replay)
		return
	}
	period, err := h.bridge.TransitionPeriod(r.Context(), organizationID, r.PathValue("periodID"), input.TargetStatus)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	if err := h.bridge.RecordCommand(r.Context(), organizationID, operation, key, hash, period); err != nil {
		writeBridgeError(w, err)
		return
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
	result, err := h.bridge.Report(r.Context(), organizationID, r.PathValue("report"), asOf)
	if err != nil {
		writeBridgeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *HTTPHandler) authorize(w http.ResponseWriter, r *http.Request) (string, bool) {
	correlationID := requestCorrelationID(r)
	w.Header().Set("X-Correlation-ID", correlationID)
	if h.authorizer == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return "", false
	}
	organizationID := r.PathValue("organizationID")
	if err := h.authorizer.Authorize(r.Context(), r.Header.Get("Authorization"), "accounting", organizationID); err != nil {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE")
		return "", false
	}
	return organizationID, true
}

func requireIdempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) < 16 || len(key) > 128 {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return "", false
	}
	return key, true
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

func requestCorrelationID(r *http.Request) string {
	if value := strings.TrimSpace(r.Header.Get("X-Correlation-ID")); value != "" {
		return value
	}
	if value := strings.TrimSpace(r.Header.Get("X-Request-ID")); value != "" {
		return value
	}
	return uuid.NewString()
}

func writeBridgeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrOrganizationNotProvisioned):
		writeError(w, http.StatusConflict, "ORG_NOT_PROVISIONED")
	case errors.Is(err, ErrPeriodLocked):
		writeError(w, http.StatusUnprocessableEntity, "PERIOD_LOCKED")
	case errors.Is(err, ErrAccountInactive):
		writeError(w, http.StatusUnprocessableEntity, "ACCOUNT_INACTIVE")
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
