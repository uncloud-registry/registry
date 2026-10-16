package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/crypto"

	"github.com/uncloud-registry/registry/internal/spec"
)

// errFeedKeySourceNotReady is the data-free error SignerFor returns for a
// registry whose provisioning state is not ready. Its text carries no key or
// address material, so every key-source failure still maps to 503 unavailable.
var errFeedKeySourceNotReady = errors.New("stamper key source: registry is not ready")

// FeedKeySource adapts the control plane's encrypted feed-key store to the
// stamper.KeySource contract: it returns a Bee signer for a registry's feed
// key, decrypted per call and never cached. The signer is only handed to the
// stamper for the duration of one StampMany call.
//
// HONEST LIMIT: the secp256k1 private key parsed from the decrypted bytes is a
// heap object that lives until GC (exactly like the existing feed-update path);
// only the plaintext BYTE buffer is zeroed by WithDecryptedFeedKey after the
// callback returns. The key is decrypted on every call and is never stored on
// FeedKeySource, Service, or any other struct.
type FeedKeySource struct {
	Service *Service
}

// SignerFor returns a signer for the registry's stored feed key, failing closed
// on any error. It verifies that the decrypted key's derived Ethereum address
// matches the registry's stored FeedOwnerAddress (case-insensitive hex, with or
// without 0x, via spec.NormalizeOwner) so a mismatched or corrupted key can
// never sign stamps the registry does not own. No error here echoes key or
// address material.
func (s *FeedKeySource) SignerFor(ctx context.Context, registryID int64) (crypto.Signer, error) {
	if s == nil || s.Service == nil {
		return nil, errors.New("stamper key source: service is not configured")
	}
	row, err := s.Service.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return nil, fmt.Errorf("stamper key source: %w", err)
	}
	// Refuse a non-ready registry BEFORE any key material is touched: a
	// failed registry (or any state other than a currently-provisioning one)
	// has no published policy yet, so it must never sign stamps. The error
	// carries no key or address material.
	//
	// A READY registry takes the ordinary path. The ONLY exception for a
	// non-ready registry is the control plane's own bootstrap publication: the
	// reconciler carries the unexported bootstrapStampCapability bound to THIS
	// registry ID on its context while it uploads and feed-publishes the policy
	// that lets the registry become ready. No externally-derived context can
	// carry it, and a capability minted for a different registry is rejected
	// (see bootstrap_stamp.go). Crucially, the exception is limited to
	// ProvisioningStateProvisioning: a failed/other registry is denied EVEN
	// with a matching capability.
	if row.ProvisioningState != ProvisioningStateReady {
		if row.ProvisioningState != ProvisioningStateProvisioning || !allowBootstrapStamp(ctx, registryID) {
			return nil, errFeedKeySourceNotReady
		}
	}
	storedOwner := spec.NormalizeOwner(row.FeedOwnerAddress)

	var signer crypto.Signer
	err = s.Service.WithDecryptedFeedKey(ctx, registryID, func(key []byte) error {
		priv, derr := crypto.DecodeSecp256k1PrivateKey(key)
		if derr != nil {
			return fmt.Errorf("stamper key source: decode feed key: %w", derr)
		}
		derived, derr := crypto.NewEthereumAddress(priv.PublicKey)
		if derr != nil {
			return fmt.Errorf("stamper key source: derive address: %w", derr)
		}
		if spec.NormalizeOwner(hex.EncodeToString(derived)) != storedOwner {
			return errors.New("stamper key source: decrypted feed key does not match the stored feed-owner address")
		}
		signer = crypto.NewDefaultSigner(priv)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if signer == nil {
		return nil, errors.New("stamper key source: no signer produced")
	}
	return signer, nil
}
