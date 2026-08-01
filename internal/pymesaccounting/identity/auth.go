// Package identity validates the short-lived, signed workload identity used by
// the private Pymes accounting ports.
package identity

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type Ed25519Authorizer struct {
	publicKeys map[string]ed25519.PublicKey
	Issuer     string
	Now        func() time.Time
}

type InternalIdentity struct {
	Subject          string
	OrganizationID   string
	Roles            []string
	RequestID        string
	CorrelationID    string
	TokenID          string
	ActorID          string
	DelegatedActorID string
}

// EffectiveActorRef returns the human or delegated actor represented by the
// workload, falling back to the signed workload subject when no user actor was
// delegated. Every candidate comes from the verified credential.
func (identity InternalIdentity) EffectiveActorRef() string {
	if value := strings.TrimSpace(identity.DelegatedActorID); value != "" {
		return value
	}
	if value := strings.TrimSpace(identity.ActorID); value != "" {
		return value
	}
	return strings.TrimSpace(identity.Subject)
}

type CredentialAuthorizer interface {
	AuthorizeCredential(
		context.Context,
		string,
		string,
		string,
	) (InternalIdentity, error)
}

type Ed25519AuthorizerConfig struct {
	Issuer                string
	JWKSJSON              string
	Environment           string
	AllowLegacyLocal      bool
	LegacyPublicKeyBase64 string
	LegacyKeyID           string
}

type ed25519JWKSet struct {
	Keys []ed25519JWK `json:"keys"`
}

type ed25519JWK struct {
	KeyType   string    `json:"kty"`
	Curve     string    `json:"crv"`
	Algorithm string    `json:"alg"`
	Use       string    `json:"use,omitempty"`
	KeyOps    *[]string `json:"key_ops,omitempty"`
	KeyID     string    `json:"kid"`
	X         string    `json:"x"`
}

func NewEd25519Authorizer(
	config Ed25519AuthorizerConfig,
) (Ed25519Authorizer, error) {
	issuer := strings.TrimSpace(config.Issuer)
	if issuer == "" {
		return Ed25519Authorizer{}, errors.New("internal issuer is required")
	}
	environment := strings.ToLower(strings.TrimSpace(config.Environment))
	if config.AllowLegacyLocal &&
		environment != "development" &&
		environment != "test" {
		return Ed25519Authorizer{}, errors.New(
			"legacy internal key compatibility is forbidden outside development or test",
		)
	}

	var (
		keys map[string]ed25519.PublicKey
		err  error
	)
	if strings.TrimSpace(config.JWKSJSON) != "" {
		keys, err = PublicKeysFromJWKS(config.JWKSJSON)
	} else {
		if !config.AllowLegacyLocal {
			return Ed25519Authorizer{}, errors.New("PYMES_INTERNAL_JWKS_JSON is required")
		}
		keyID := strings.TrimSpace(config.LegacyKeyID)
		key, keyErr := PublicKeyFromBase64(config.LegacyPublicKeyBase64)
		if keyID == "" || keyErr != nil {
			return Ed25519Authorizer{}, errors.New(
				"legacy local Ed25519 public key and kid are required",
			)
		}
		keys = map[string]ed25519.PublicKey{keyID: key}
	}
	if err != nil {
		return Ed25519Authorizer{}, err
	}
	return Ed25519Authorizer{publicKeys: keys, Issuer: issuer}, nil
}

func (authorizer Ed25519Authorizer) Authorize(
	ctx context.Context,
	authorization string,
	audience string,
	organizationID string,
) error {
	_, err := authorizer.AuthorizeCredential(
		ctx,
		authorization,
		audience,
		organizationID,
	)
	return err
}

func (authorizer Ed25519Authorizer) AuthorizeCredential(
	_ context.Context,
	authorization string,
	audience string,
	organizationID string,
) (InternalIdentity, error) {
	if len(authorizer.publicKeys) == 0 ||
		strings.TrimSpace(authorizer.Issuer) == "" {
		return InternalIdentity{}, errors.New("internal verifier not configured")
	}
	if !strings.HasPrefix(authorization, "Bearer ") {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	token := strings.TrimPrefix(authorization, "Bearer ")
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	var header struct {
		Algorithm string `json:"alg"`
		Type      string `json:"typ"`
		KeyID     string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil ||
		header.Algorithm != "EdDSA" ||
		(header.Type != "" && header.Type != "JWT") ||
		strings.TrimSpace(header.KeyID) == "" {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	publicKey, ok := authorizer.publicKeys[header.KeyID]
	if !ok {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil ||
		!ed25519.Verify(
			publicKey,
			[]byte(parts[0]+"."+parts[1]),
			signature,
		) {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return InternalIdentity{}, errors.New("invalid internal credential")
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
		CorrelationID  string   `json:"correlation_id"`
		TokenID        string   `json:"jti"`
		ActorID        string   `json:"actor_id"`
		DelegatedActor string   `json:"delegated_actor_id"`
		KeyID          string   `json:"kid"`
	}
	if err = json.Unmarshal(payload, &claims); err != nil {
		return InternalIdentity{}, errors.New("invalid internal credential")
	}
	now := time.Now
	if authorizer.Now != nil {
		now = authorizer.Now
	}
	nowUnix := now().UTC().Unix()
	hasServiceRole := false
	for _, role := range claims.Roles {
		if strings.TrimSpace(role) == "" {
			return InternalIdentity{}, errors.New(
				"internal credential claim mismatch",
			)
		}
		if role == "service" {
			hasServiceRole = true
		}
	}
	if claims.Issuer != authorizer.Issuer ||
		claims.Audience != audience ||
		claims.OrganizationID != organizationID ||
		!validRequiredIdentityClaim(claims.Subject) ||
		!hasServiceRole ||
		claims.IssuedAt <= 0 ||
		claims.IssuedAt > nowUnix+30 ||
		claims.ExpiresAt <= nowUnix ||
		claims.ExpiresAt <= claims.IssuedAt ||
		claims.ExpiresAt-claims.IssuedAt > 300 ||
		!validRequiredIdentityClaim(claims.RequestID) ||
		!validRequiredIdentityClaim(claims.CorrelationID) ||
		!validRequiredIdentityClaim(claims.TokenID) ||
		!validOptionalIdentityClaim(claims.ActorID) ||
		!validOptionalIdentityClaim(claims.DelegatedActor) ||
		(claims.KeyID != "" && claims.KeyID != header.KeyID) {
		return InternalIdentity{}, errors.New(
			"internal credential claim mismatch",
		)
	}
	return InternalIdentity{
		Subject:          claims.Subject,
		OrganizationID:   claims.OrganizationID,
		Roles:            append([]string(nil), claims.Roles...),
		RequestID:        claims.RequestID,
		CorrelationID:    claims.CorrelationID,
		TokenID:          claims.TokenID,
		ActorID:          strings.TrimSpace(claims.ActorID),
		DelegatedActorID: strings.TrimSpace(claims.DelegatedActor),
	}, nil
}

func validOptionalIdentityClaim(value string) bool {
	return value == "" ||
		(strings.TrimSpace(value) == value && len(value) <= 255)
}

func validRequiredIdentityClaim(value string) bool {
	return strings.TrimSpace(value) == value &&
		value != "" &&
		len(value) <= 255
}

func PublicKeysFromJWKS(value string) (map[string]ed25519.PublicKey, error) {
	var set ed25519JWKSet
	if err := json.Unmarshal([]byte(value), &set); err != nil {
		return nil, errors.New("PYMES_INTERNAL_JWKS_JSON must be valid JSON")
	}
	if len(set.Keys) == 0 {
		return nil, errors.New(
			"PYMES_INTERNAL_JWKS_JSON must contain at least one key",
		)
	}

	keys := make(map[string]ed25519.PublicKey, len(set.Keys))
	for _, candidate := range set.Keys {
		keyID := strings.TrimSpace(candidate.KeyID)
		if candidate.KeyType != "OKP" ||
			candidate.Curve != "Ed25519" ||
			candidate.Algorithm != "EdDSA" ||
			keyID == "" ||
			strings.TrimSpace(candidate.X) == "" ||
			(candidate.Use != "" && candidate.Use != "sig") ||
			!allowsVerification(candidate.KeyOps) {
			return nil, errors.New(
				"PYMES_INTERNAL_JWKS_JSON contains a non-verification Ed25519 key",
			)
		}
		if _, duplicate := keys[keyID]; duplicate {
			return nil, errors.New(
				"PYMES_INTERNAL_JWKS_JSON contains duplicate kid values",
			)
		}
		raw, err := base64.RawURLEncoding.DecodeString(candidate.X)
		if err != nil ||
			len(raw) != ed25519.PublicKeySize ||
			base64.RawURLEncoding.EncodeToString(raw) != candidate.X {
			return nil, errors.New(
				"PYMES_INTERNAL_JWKS_JSON contains an invalid Ed25519 coordinate",
			)
		}
		keys[keyID] = ed25519.PublicKey(append([]byte(nil), raw...))
	}
	return keys, nil
}

func allowsVerification(keyOps *[]string) bool {
	if keyOps == nil {
		return true
	}
	hasVerify := false
	for _, operation := range *keyOps {
		if strings.TrimSpace(operation) == "" {
			return false
		}
		if operation == "verify" {
			hasVerify = true
		}
	}
	return hasVerify
}

func PublicKeyFromBase64(value string) (ed25519.PublicKey, error) {
	bytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil || len(bytes) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key")
	}
	return ed25519.PublicKey(bytes), nil
}

func JWKSForPublicKeys(keys map[string]ed25519.PublicKey) (string, error) {
	set := ed25519JWKSet{Keys: make([]ed25519JWK, 0, len(keys))}
	for keyID, publicKey := range keys {
		if strings.TrimSpace(keyID) == "" ||
			len(publicKey) != ed25519.PublicKeySize {
			return "", errors.New(
				"valid Ed25519 keys and kid values are required",
			)
		}
		set.Keys = append(set.Keys, ed25519JWK{
			KeyType: "OKP", Curve: "Ed25519", Algorithm: "EdDSA", Use: "sig",
			KeyID: keyID, X: base64.RawURLEncoding.EncodeToString(publicKey),
		})
	}
	if len(set.Keys) == 0 {
		return "", errors.New("at least one Ed25519 key is required")
	}
	encoded, err := json.Marshal(set)
	if err != nil {
		return "", fmt.Errorf("marshal Ed25519 JWKS: %w", err)
	}
	return string(encoded), nil
}
