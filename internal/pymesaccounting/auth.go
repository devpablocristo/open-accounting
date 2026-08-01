package pymesaccounting

import (
	"crypto/ed25519"

	"github.com/HMB-research/open-accounting/internal/pymesaccounting/identity"
)

// Compatibility aliases keep the private adapter API stable while the
// verifier lives in its own inward-only package.
type Ed25519Authorizer = identity.Ed25519Authorizer
type InternalIdentity = identity.InternalIdentity
type CredentialAuthorizer = identity.CredentialAuthorizer
type Ed25519AuthorizerConfig = identity.Ed25519AuthorizerConfig

func NewEd25519Authorizer(
	config Ed25519AuthorizerConfig,
) (Ed25519Authorizer, error) {
	return identity.NewEd25519Authorizer(config)
}

func PublicKeysFromJWKS(value string) (map[string]ed25519.PublicKey, error) {
	return identity.PublicKeysFromJWKS(value)
}

func PublicKeyFromBase64(value string) (ed25519.PublicKey, error) {
	return identity.PublicKeyFromBase64(value)
}

func JWKSForPublicKeys(keys map[string]ed25519.PublicKey) (string, error) {
	return identity.JWKSForPublicKeys(keys)
}
