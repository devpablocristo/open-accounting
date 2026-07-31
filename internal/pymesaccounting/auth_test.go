package pymesaccounting

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"
)

func TestEd25519AuthorizerValidatesWorkloadClaims(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	authorizer := Ed25519Authorizer{PublicKey: publicKey, Issuer: "pymes-v3", Now: func() time.Time { return now }}
	valid := signedToken(t, privateKey, map[string]any{
		"iss": "pymes-v3", "aud": "accounting", "sub": "worker:accounting",
		"org_id": "org_acme", "roles": []string{"service"}, "request_id": "req-1",
		"jti": "token-1", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
	}, map[string]any{"alg": "EdDSA", "typ": "JWT"})
	if err := authorizer.Authorize(context.Background(), "Bearer "+valid, "accounting", "org_acme"); err != nil {
		t.Fatalf("valid token rejected: %v", err)
	}

	cases := []struct {
		name   string
		claims map[string]any
		header map[string]any
	}{
		{"wrong algorithm", map[string]any{
			"iss": "pymes-v3", "aud": "accounting", "sub": "worker:accounting", "org_id": "org_acme",
			"roles": []string{"service"}, "request_id": "req-1", "jti": "token-1",
			"iat": now.Unix(), "exp": now.Add(time.Minute).Unix(),
		}, map[string]any{"alg": "none", "typ": "JWT"}},
		{"missing service role", map[string]any{
			"iss": "pymes-v3", "aud": "accounting", "sub": "worker:accounting", "org_id": "org_acme",
			"roles": []string{"viewer"}, "request_id": "req-1", "jti": "token-1",
			"iat": now.Unix(), "exp": now.Add(time.Minute).Unix(),
		}, map[string]any{"alg": "EdDSA", "typ": "JWT"}},
		{"too long", map[string]any{
			"iss": "pymes-v3", "aud": "accounting", "sub": "worker:accounting", "org_id": "org_acme",
			"roles": []string{"service"}, "request_id": "req-1", "jti": "token-1",
			"iat": now.Unix(), "exp": now.Add(6 * time.Minute).Unix(),
		}, map[string]any{"alg": "EdDSA", "typ": "JWT"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			token := signedToken(t, privateKey, test.claims, test.header)
			if err := authorizer.Authorize(context.Background(), "Bearer "+token, "accounting", "org_acme"); err == nil {
				t.Fatal("invalid token accepted")
			}
		})
	}
	if err := authorizer.Authorize(context.Background(), valid, "accounting", "org_acme"); err == nil {
		t.Fatal("token without bearer scheme accepted")
	}
}

func signedToken(t *testing.T, privateKey ed25519.PrivateKey, claims, header map[string]any) string {
	t.Helper()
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
