package pymesaccounting

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestEd25519AuthorizerAcceptsOverlappingRotationKeys(t *testing.T) {
	currentPublic, currentPrivate := generateEd25519Key(t)
	previousPublic, previousPrivate := generateEd25519Key(t)
	jwks, err := JWKSForPublicKeys(map[string]ed25519.PublicKey{
		"2026-07-current":  currentPublic,
		"2026-06-previous": previousPublic,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer, err := NewEd25519Authorizer(Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: jwks})
	if err != nil {
		t.Fatal(err)
	}
	authorizer.Now = func() time.Time { return now }

	for _, test := range []struct {
		name       string
		keyID      string
		privateKey ed25519.PrivateKey
	}{
		{name: "current", keyID: "2026-07-current", privateKey: currentPrivate},
		{name: "previous", keyID: "2026-06-previous", privateKey: previousPrivate},
	} {
		t.Run(test.name, func(t *testing.T) {
			token := workloadToken(t, test.privateKey, test.keyID, now, nil, nil)
			if err := authorizer.Authorize(context.Background(), "Bearer "+token, "accounting", "org_acme"); err != nil {
				t.Fatalf("valid token rejected: %v", err)
			}
			identity, err := authorizer.AuthorizeCredential(
				context.Background(),
				"Bearer "+token,
				"accounting",
				"org_acme",
			)
			if err != nil {
				t.Fatalf("valid credential metadata rejected: %v", err)
			}
			if identity.Subject != "worker:accounting" ||
				identity.OrganizationID != "org_acme" ||
				identity.RequestID != "req-1" ||
				identity.CorrelationID != "correlation-1" ||
				identity.TokenID != "token-1" ||
				identity.ActorID != "user-1" ||
				identity.DelegatedActorID != "delegate-1" ||
				identity.EffectiveActorRef() != "delegate-1" ||
				len(identity.Roles) != 1 ||
				identity.Roles[0] != "service" {
				t.Fatalf("identity=%+v", identity)
			}
		})
	}
}

func TestEd25519AuthorizerRejectsHeaderAndSignatureFailures(t *testing.T) {
	currentPublic, currentPrivate := generateEd25519Key(t)
	_, previousPrivate := generateEd25519Key(t)
	jwks, err := JWKSForPublicKeys(map[string]ed25519.PublicKey{"current": currentPublic})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer, err := NewEd25519Authorizer(Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: jwks})
	if err != nil {
		t.Fatal(err)
	}
	authorizer.Now = func() time.Time { return now }

	cases := []struct {
		name       string
		keyID      string
		privateKey ed25519.PrivateKey
		header     map[string]any
		claims     map[string]any
	}{
		{name: "missing kid", keyID: "current", privateKey: currentPrivate, header: map[string]any{"kid": nil}},
		{name: "unknown kid", keyID: "unknown", privateKey: currentPrivate},
		{name: "wrong algorithm", keyID: "current", privateKey: currentPrivate, header: map[string]any{"alg": "RS256"}},
		{name: "wrong type", keyID: "current", privateKey: currentPrivate, header: map[string]any{"typ": "JWE"}},
		{name: "kid signature mismatch", keyID: "current", privateKey: previousPrivate},
		{name: "payload kid mismatch", keyID: "current", privateKey: currentPrivate, claims: map[string]any{"kid": "previous"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			token := workloadToken(t, test.privateKey, test.keyID, now, test.claims, test.header)
			if err := authorizer.Authorize(context.Background(), "Bearer "+token, "accounting", "org_acme"); err == nil {
				t.Fatal("invalid token accepted")
			}
		})
	}

	valid := workloadToken(t, currentPrivate, "current", now, nil, nil)
	for _, authorization := range []string{valid, "Basic " + valid, "Bearer ", "Bearer " + valid + " trailing"} {
		if err := authorizer.Authorize(context.Background(), authorization, "accounting", "org_acme"); err == nil {
			t.Fatalf("invalid authorization accepted: %q", authorization)
		}
	}
}

func TestEd25519AuthorizerRejectsInvalidRequiredClaims(t *testing.T) {
	publicKey, privateKey := generateEd25519Key(t)
	jwks, err := JWKSForPublicKeys(map[string]ed25519.PublicKey{"current": publicKey})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer, err := NewEd25519Authorizer(Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: jwks})
	if err != nil {
		t.Fatal(err)
	}
	authorizer.Now = func() time.Time { return now }

	cases := []struct {
		name   string
		claims map[string]any
	}{
		{name: "issuer", claims: map[string]any{"iss": "other"}},
		{name: "audience", claims: map[string]any{"aud": "fiscal"}},
		{name: "organization", claims: map[string]any{"org_id": "org_other"}},
		{name: "missing organization", claims: map[string]any{"org_id": nil}},
		{name: "subject", claims: map[string]any{"sub": ""}},
		{name: "service role", claims: map[string]any{"roles": []string{"viewer"}}},
		{name: "empty role", claims: map[string]any{"roles": []string{"service", ""}}},
		{name: "request id", claims: map[string]any{"request_id": ""}},
		{name: "correlation id", claims: map[string]any{"correlation_id": ""}},
		{name: "missing correlation id", claims: map[string]any{"correlation_id": nil}},
		{name: "token id", claims: map[string]any{"jti": ""}},
		{name: "whitespace actor id", claims: map[string]any{"actor_id": " "}},
		{name: "whitespace delegated actor", claims: map[string]any{"delegated_actor_id": " "}},
		{name: "zero issued at", claims: map[string]any{"iat": int64(0)}},
		{name: "future issued at", claims: map[string]any{"iat": now.Add(31 * time.Second).Unix()}},
		{name: "expired", claims: map[string]any{"exp": now.Unix()}},
		{name: "expiry before issued at", claims: map[string]any{"iat": now.Add(time.Second).Unix(), "exp": now.Add(time.Second).Unix()}},
		{name: "lifetime too long", claims: map[string]any{"exp": now.Add(301 * time.Second).Unix()}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			token := workloadToken(t, privateKey, "current", now, test.claims, nil)
			if err := authorizer.Authorize(context.Background(), "Bearer "+token, "accounting", "org_acme"); err == nil {
				t.Fatal("invalid claims accepted")
			}
		})
	}
}

func TestEd25519AuthorizerRejectsTamperedActorClaims(t *testing.T) {
	publicKey, privateKey := generateEd25519Key(t)
	jwks, err := JWKSForPublicKeys(map[string]ed25519.PublicKey{"current": publicKey})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer, err := NewEd25519Authorizer(
		Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: jwks},
	)
	if err != nil {
		t.Fatal(err)
	}
	authorizer.Now = func() time.Time { return now }
	token := workloadToken(t, privateKey, "current", now, nil, nil)
	parts := strings.Split(token, ".")
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	claims["delegated_actor_id"] = "attacker"
	tamperedPayload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	parts[1] = base64.RawURLEncoding.EncodeToString(tamperedPayload)
	if err := authorizer.Authorize(
		context.Background(),
		"Bearer "+strings.Join(parts, "."),
		"accounting",
		"org_acme",
	); err == nil {
		t.Fatal("tampered delegated actor accepted")
	}
}

func TestInternalIdentityActorPrecedence(t *testing.T) {
	for _, test := range []struct {
		name     string
		identity InternalIdentity
		want     string
	}{
		{
			name: "delegated actor",
			identity: InternalIdentity{
				Subject: "worker", ActorID: "actor",
				DelegatedActorID: "delegate",
			},
			want: "delegate",
		},
		{
			name:     "actor",
			identity: InternalIdentity{Subject: "worker", ActorID: "actor"},
			want:     "actor",
		},
		{
			name:     "workload",
			identity: InternalIdentity{Subject: "worker"},
			want:     "worker",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.identity.EffectiveActorRef(); got != test.want {
				t.Fatalf("actor=%q want=%q", got, test.want)
			}
		})
	}
}

func TestEd25519AuthorizerRejectsInvalidJWKS(t *testing.T) {
	publicKey, _ := generateEd25519Key(t)
	valid := validJWK(publicKey, "current")
	invalidSets := []any{
		map[string]any{"keys": []any{}},
		map[string]any{"keys": []any{valid, valid}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"kid": ""})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"alg": "RS256"})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"kty": "RSA"})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"crv": "X25519"})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"use": "enc"})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"key_ops": []string{"sign"}})}},
		map[string]any{"keys": []any{mergeJWK(valid, map[string]any{"x": "AA"})}},
	}
	if _, err := NewEd25519Authorizer(Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: "{"}); err == nil {
		t.Fatal("malformed JWKS accepted")
	}
	for _, set := range invalidSets {
		encoded, err := json.Marshal(set)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewEd25519Authorizer(Ed25519AuthorizerConfig{Issuer: "pymes-v3", JWKSJSON: string(encoded)}); err == nil {
			t.Fatalf("invalid JWKS accepted: %s", encoded)
		}
	}
}

func TestEd25519AuthorizerLegacyKeyIsExplicitAndLocalOnly(t *testing.T) {
	publicKey, privateKey := generateEd25519Key(t)
	encoded := base64.StdEncoding.EncodeToString(publicKey)
	base := Ed25519AuthorizerConfig{
		Issuer:                "pymes-v3",
		AllowLegacyLocal:      true,
		LegacyPublicKeyBase64: encoded,
		LegacyKeyID:           "local-dev-1",
	}
	production := base
	production.Environment = "production"
	if _, err := NewEd25519Authorizer(production); err == nil {
		t.Fatal("legacy key accepted in production")
	}
	unmarked := base
	unmarked.Environment = ""
	if _, err := NewEd25519Authorizer(unmarked); err == nil {
		t.Fatal("legacy key accepted without an explicit local environment")
	}

	local := base
	local.Environment = "development"
	authorizer, err := NewEd25519Authorizer(local)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer.Now = func() time.Time { return now }
	token := workloadToken(t, privateKey, "local-dev-1", now, nil, nil)
	if err := authorizer.Authorize(context.Background(), "Bearer "+token, "accounting", "org_acme"); err != nil {
		t.Fatalf("explicit local compatibility rejected: %v", err)
	}
}

func generateEd25519Key(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return publicKey, privateKey
}

func workloadToken(t *testing.T, privateKey ed25519.PrivateKey, keyID string, now time.Time, claimsOverride, headerOverride map[string]any) string {
	t.Helper()
	header := map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": keyID}
	claims := map[string]any{
		"iss": "pymes-v3", "aud": "accounting", "sub": "worker:accounting",
		"org_id": "org_acme", "roles": []string{"service"}, "request_id": "req-1",
		"correlation_id": "correlation-1", "jti": "token-1",
		"actor_id": "user-1", "delegated_actor_id": "delegate-1",
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "kid": keyID,
	}
	mergeTokenValues(header, headerOverride)
	mergeTokenValues(claims, claimsOverride)
	encode := func(value any) string {
		bytes, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(bytes)
	}
	unsigned := encode(header) + "." + encode(claims)
	signature := ed25519.Sign(privateKey, []byte(unsigned))
	return unsigned + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func mergeTokenValues(target, values map[string]any) {
	for key, value := range values {
		if value == nil {
			delete(target, key)
			continue
		}
		target[key] = value
	}
}

func validJWK(publicKey ed25519.PublicKey, keyID string) map[string]any {
	return map[string]any{
		"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig",
		"key_ops": []string{"verify"}, "kid": keyID,
		"x": base64.RawURLEncoding.EncodeToString(publicKey),
	}
}

func mergeJWK(source, changes map[string]any) map[string]any {
	result := make(map[string]any, len(source)+len(changes))
	for key, value := range source {
		result[key] = value
	}
	for key, value := range changes {
		result[key] = value
	}
	return result
}
