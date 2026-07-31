package pymesaccounting

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Ed25519Authorizer validates the short-lived Pymes internal credential.
type Ed25519Authorizer struct {
	PublicKey ed25519.PublicKey
	Issuer    string
	Now       func() time.Time
}

func (a Ed25519Authorizer) Authorize(_ context.Context, authorization, audience, organizationID string) error {
	if len(a.PublicKey) != ed25519.PublicKeySize || a.Issuer == "" {
		return errors.New("internal verifier not configured")
	}
	if !strings.HasPrefix(authorization, "Bearer ") {
		return errors.New("invalid internal credential")
	}
	parts := strings.Split(strings.TrimSpace(strings.TrimPrefix(authorization, "Bearer ")), ".")
	if len(parts) != 3 {
		return errors.New("invalid internal credential")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return errors.New("invalid internal credential")
	}
	var header struct {
		Algorithm string `json:"alg"`
		Type      string `json:"typ"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil || header.Algorithm != "EdDSA" || (header.Type != "" && header.Type != "JWT") {
		return errors.New("invalid internal credential")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !ed25519.Verify(a.PublicKey, []byte(parts[0]+"."+parts[1]), signature) {
		return errors.New("invalid internal credential")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return errors.New("invalid internal credential")
	}
	var claims struct {
		Issuer         string   `json:"iss"`
		Audience       string   `json:"aud"`
		Subject        string   `json:"sub"`
		OrganizationID string   `json:"org_id"`
		Roles          []string `json:"roles"`
		IssuedAt       int64    `json:"iat"`
		ExpiresAt      int64    `json:"exp"`
		RequestID      string   `json:"request_id"`
		TokenID        string   `json:"jti"`
	}
	if err = json.Unmarshal(payload, &claims); err != nil {
		return errors.New("invalid internal credential")
	}
	now := time.Now
	if a.Now != nil {
		now = a.Now
	}
	nowUnix := now().UTC().Unix()
	hasServiceRole := false
	for _, role := range claims.Roles {
		if role == "service" {
			hasServiceRole = true
			break
		}
	}
	if claims.Issuer != a.Issuer || claims.Audience != audience || claims.OrganizationID != organizationID ||
		strings.TrimSpace(claims.Subject) == "" || !hasServiceRole || claims.IssuedAt <= 0 ||
		claims.IssuedAt > nowUnix+30 || claims.ExpiresAt <= nowUnix ||
		claims.ExpiresAt <= claims.IssuedAt || claims.ExpiresAt-claims.IssuedAt > 300 ||
		claims.RequestID == "" || claims.TokenID == "" {
		return errors.New("internal credential claim mismatch")
	}
	return nil
}

func PublicKeyFromBase64(value string) (ed25519.PublicKey, error) {
	bytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil || len(bytes) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key")
	}
	return ed25519.PublicKey(bytes), nil
}
