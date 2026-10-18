package controlplane

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
)

// TestFeedKeySourceSignsWithBeeOracle proves the signer the key source returns
// is the registry's real feed key, cross-checked with Bee's own crypto package.
func TestFeedKeySourceSignsWithBeeOracle(t *testing.T) {
	w := newStampWorld(t)
	src := &FeedKeySource{Service: w.service}

	signer, err := src.SignerFor(context.Background(), w.registry.ID)
	if err != nil {
		t.Fatalf("signer for: %v", err)
	}
	got, err := signer.EthereumAddress()
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	if strings.ToLower(got.Hex()) != strings.ToLower(w.registry.FeedOwnerAddress) {
		t.Fatal("signer address does not match the stored feed owner")
	}

	// Bee's Recover must recover the same key for a signature this signer made.
	msg := []byte("stamp-key-source-oracle")
	sig, err := signer.Sign(msg)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	pub, err := crypto.Recover(sig, msg)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	rec, err := crypto.NewEthereumAddress(*pub)
	if err != nil {
		t.Fatalf("address: %v", err)
	}
	if !strings.EqualFold(hex.EncodeToString(rec), strings.TrimPrefix(w.registry.FeedOwnerAddress, "0x")) {
		t.Fatal("recovered address does not match the stored feed owner")
	}
}

// TestFeedKeySourceRejectsMismatchedOwner proves the ownership check fails
// closed (and leaks no key/address material) when the decrypted key does not
// derive the stored feed-owner address.
func TestFeedKeySourceRejectsMismatchedOwner(t *testing.T) {
	w := newStampWorld(t)
	ctx := context.Background()

	otherKey, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	raw, err := crypto.EncodeSecp256k1PrivateKey(otherKey)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	fakeOwner := "0x" + strings.Repeat("ab", 20)
	enc, err := w.service.FeedKeys.Encrypt(w.registry.ID, fakeOwner, raw)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if _, err := w.store.DB.Exec(`update registries
		set feed_owner_address = ?, feed_key_ciphertext = ?, feed_key_nonce = ?, feed_key_version = ?
		where id = ?`, fakeOwner, enc.Ciphertext, enc.Nonce, enc.KeyVersion, w.registry.ID); err != nil {
		t.Fatalf("replace key row: %v", err)
	}

	_, err = (&FeedKeySource{Service: w.service}).SignerFor(ctx, w.registry.ID)
	if err == nil {
		t.Fatal("expected mismatch to fail closed")
	}
	if strings.Contains(err.Error(), hex.EncodeToString(raw)) {
		t.Fatal("error must not carry key material")
	}
}

func TestFeedKeySourceUnknownRegistry(t *testing.T) {
	w := newStampWorld(t)
	if _, err := (&FeedKeySource{Service: w.service}).SignerFor(context.Background(), 999999); err == nil {
		t.Fatal("expected unknown registry to error")
	}
}

// TestFeedKeySourceNotCached proves the key is decrypted per call: after the
// stored key row is replaced, the next SignerFor uses the new key.
func TestFeedKeySourceNotCached(t *testing.T) {
	w := newStampWorld(t)
	ctx := context.Background()
	src := &FeedKeySource{Service: w.service}

	first, err := src.SignerFor(ctx, w.registry.ID)
	if err != nil {
		t.Fatalf("first signer: %v", err)
	}
	firstAddr, _ := first.EthereumAddress()

	key2, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	raw2, err := crypto.EncodeSecp256k1PrivateKey(key2)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	addr2, err := crypto.NewEthereumAddress(key2.PublicKey)
	if err != nil {
		t.Fatalf("address: %v", err)
	}
	owner2 := "0x" + hex.EncodeToString(addr2)
	enc2, err := w.service.FeedKeys.Encrypt(w.registry.ID, owner2, raw2)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if _, err := w.store.DB.Exec(`update registries
		set feed_owner_address = ?, feed_key_ciphertext = ?, feed_key_nonce = ?, feed_key_version = ?
		where id = ?`, owner2, enc2.Ciphertext, enc2.Nonce, enc2.KeyVersion, w.registry.ID); err != nil {
		t.Fatalf("replace key row: %v", err)
	}

	second, err := src.SignerFor(ctx, w.registry.ID)
	if err != nil {
		t.Fatalf("second signer: %v", err)
	}
	secondAddr, _ := second.EthereumAddress()
	if strings.ToLower(secondAddr.Hex()) != strings.ToLower(owner2) {
		t.Fatal("second call must use the replacement key (nothing cached)")
	}
	if firstAddr == secondAddr {
		t.Fatal("expected a different key after replacement")
	}
}

// TestFeedKeySourceRefusesNonReadyRegistry proves SignerFor refuses a registry
// whose provisioning_state is not 'ready' BEFORE it touches any key, with the
// data-free not-ready sentinel. The 'valid key' case is the sharp one: without
// the guard the key decrypts and the request reserves stamps, so the assertion
// that the endpoint answers 503 with no stamp_items row is what proves the
// refusal. The 'garbage key' case shows the error identity is the not-ready
// sentinel, not the decode failure an unguarded path would yield (and never a
// panic). "Never decrypted" is asserted through that error identity, not by
// instrumenting Decrypt.
func TestFeedKeySourceRefusesNonReadyRegistry(t *testing.T) {
	key := generateStampWorldKey(t)
	validRaw, err := crypto.EncodeSecp256k1PrivateKey(key)
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}
	validOwner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	cases := []struct {
		name     string
		key      []byte
		ownerHex string
	}{
		{"valid key", validRaw, "0x" + hex.EncodeToString(validOwner)},
		{"garbage key", []byte("this is not a secp256k1 private key"), "0x" + strings.Repeat("ab", 20)},
	}
	for _, state := range []string{ProvisioningStateProvisioning, ProvisioningStateFailed} {
		for _, tc := range cases {
			t.Run(state+"/"+tc.name, func(t *testing.T) {
				w := newStampWorld(t)
				ctx := context.Background()
				reg, err := w.store.CreateRegistry(ctx, Registry{
					Slug: "notready", Host: "notready.test", OwnerUserID: w.registry.OwnerUserID,
					FeedOwnerAddress: tc.ownerHex, DefaultStampBatchID: "batch-1", AnonymousPull: true,
				}, w.service.FeedKeys, tc.key)
				if err != nil {
					t.Fatalf("create registry: %v", err)
				}
				updateSQL := `update registries set provisioning_state = ? where id = ?`
				if state == ProvisioningStateFailed {
					updateSQL = `update registries set provisioning_state = ?, failure_reason = 'x', retry_from_state = 'publishing', retryable = 1 where id = ?`
				}
				if _, err := w.store.DB.ExecContext(ctx, updateSQL, state, reg.ID); err != nil {
					t.Fatalf("set provisioning state: %v", err)
				}

				signer, err := (&FeedKeySource{Service: w.service}).SignerFor(ctx, reg.ID)
				if signer != nil {
					t.Fatal("non-ready registry must not yield a signer")
				}
				if !errors.Is(err, errFeedKeySourceNotReady) {
					t.Fatalf("SignerFor error = %v, want the not-ready sentinel (key must not be touched)", err)
				}
				if msg := err.Error(); strings.Contains(strings.ToLower(msg), strings.TrimPrefix(tc.ownerHex, "0x")) ||
					strings.Contains(msg, hex.EncodeToString(tc.key)) {
					t.Fatalf("not-ready error leaked key/address material: %q", msg)
				}

				batchID := e32(4000 + len(tc.name))
				insertStampBatch(t, w.store.DB, batchID, reg.ID, 20, nil)
				body := mustStampBody(t, stampReqJSON{RegistryID: reg.ID, BatchID: hexAddr(batchID),
					Items: []stampItemJSON{{Addr: hexAddr(bucketAddr(300, 1))}}})
				rec := postStamps(t, w.srv, testInternalSecret, body)
				if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "{\"error\":\"unavailable\"}\n" {
					t.Fatalf("got %d %q want 503 unavailable", rec.Code, rec.Body.String())
				}
				if n := countStampItems(t, w.store.DB, batchID); n != 0 {
					t.Fatalf("non-ready registry reserved %d stamp_items, want 0", n)
				}
			})
		}
	}
}

func generateStampWorldKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return key
}
