// Package pymesaccountingadminhttp exposes the private provisioning adapter
// called directly by the Pymes control plane. It must be deployed with
// internal-only ingress, Cloud Run IAM and an administrative database identity.
package pymesaccountingadminhttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	pymesaccountingadmin "github.com/HMB-research/open-accounting/internal/database/pymesaccountingadmin"
	"github.com/HMB-research/open-accounting/internal/pymesaccounting/identity"
)

const (
	accountingAudience = "accounting-provisioning"
	maxRequestBody     = 64 << 10
	readinessTimeout   = 3 * time.Second
	provisionTimeout   = 25 * time.Second
)

type Provisioner interface {
	Ping(context.Context) error
	ProvisionOrganization(
		context.Context,
		pymesaccountingadmin.ProvisionCommand,
	) (pymesaccountingadmin.Result, error)
}

type Handler struct {
	provisioner Provisioner
	authorizer  identity.CredentialAuthorizer
}

func NewHandler(
	provisioner Provisioner,
	authorizer identity.CredentialAuthorizer,
) http.Handler {
	handler := &Handler{provisioner: provisioner, authorizer: authorizer}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.health)
	mux.HandleFunc("GET /readyz", handler.ready)
	mux.HandleFunc(
		"PUT /internal/v1/organizations/{organizationID}",
		handler.provisionOrganization,
	)
	return secureHeaders(mux)
}

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()
	if h.provisioner == nil || h.provisioner.Ping(ctx) != nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handler) provisionOrganization(w http.ResponseWriter, r *http.Request) {
	correlationID := strings.TrimSpace(r.Header.Get("X-Correlation-ID"))
	organizationID := strings.TrimSpace(r.PathValue("organizationID"))
	if h.authorizer == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}
	identity, err := h.authorizer.AuthorizeCredential(
		r.Context(),
		r.Header.Get("Authorization"),
		accountingAudience,
		organizationID,
	)
	if err != nil ||
		identity.OrganizationID != organizationID ||
		strings.TrimSpace(identity.Subject) == "" ||
		strings.TrimSpace(identity.RequestID) == "" ||
		strings.TrimSpace(identity.CorrelationID) == "" ||
		strings.TrimSpace(identity.TokenID) == "" ||
		correlationID == "" ||
		correlationID != identity.CorrelationID {
		writeError(w, http.StatusUnauthorized, "UNAUTHORIZED_SERVICE")
		return
	}
	w.Header().Set("X-Correlation-ID", identity.CorrelationID)

	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	requestID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	payloadHash := strings.TrimSpace(r.Header.Get("X-Payload-Digest"))
	if len(idempotencyKey) < 16 || len(idempotencyKey) > 128 ||
		requestID == "" || requestID != identity.RequestID ||
		len(correlationID) > 255 ||
		len(payloadHash) != sha256.Size*2 || !isLowerHex(payloadHash) {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}

	var input struct {
		OrganizationID string `json:"organization_id"`
		DisplayName    string `json:"display_name"`
	}
	if err := decodeJSON(w, r, &input); err != nil ||
		input.OrganizationID != organizationID ||
		strings.TrimSpace(input.DisplayName) == "" {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	sum := sha256.Sum256(encoded)
	computedHash := hex.EncodeToString(sum[:])
	if subtle.ConstantTimeCompare([]byte(payloadHash), []byte(computedHash)) != 1 {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR")
		return
	}
	if h.provisioner == nil {
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), provisionTimeout)
	defer cancel()
	result, err := h.provisioner.ProvisionOrganization(
		ctx,
		pymesaccountingadmin.ProvisionCommand{
			OrganizationID: organizationID,
			DisplayName:    input.DisplayName,
			IdempotencyKey: idempotencyKey,
			PayloadHash:    payloadHash,
			RequestID:      requestID,
			CorrelationID:  correlationID,
			ActorRef:       identity.EffectiveActorRef(),
			WorkloadRef:    identity.Subject,
			TokenID:        identity.TokenID,
		},
	)
	if err != nil {
		writeProvisionError(w, err)
		return
	}
	status := http.StatusCreated
	if result.Replayed {
		status = http.StatusOK
	}
	// Schema and tenant identifiers remain inside the administrative boundary.
	writeJSON(w, status, map[string]string{
		"organization_id": organizationID,
		"status":          "ready",
	})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain one JSON value")
	}
	return nil
}

func writeProvisionError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pymesaccountingadmin.ErrIdempotencyKeyReused):
		writeError(w, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED")
	case errors.Is(err, pymesaccountingadmin.ErrMappingConflict):
		writeError(w, http.StatusConflict, "ORGANIZATION_MAPPING_CONFLICT")
	case errors.Is(err, pymesaccountingadmin.ErrInvalidCommand):
		writeError(w, http.StatusUnprocessableEntity, "VALIDATION_ERROR")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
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
		"code":           code,
		"title":          code,
		"correlation_id": correlationID,
	})
}

func isLowerHex(value string) bool {
	for _, character := range value {
		if (character < '0' || character > '9') &&
			(character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

// Compile-time assertion documents that the production verifier exposes the
// signed identity metadata required by this private boundary.
var _ identity.CredentialAuthorizer = identity.Ed25519Authorizer{}
