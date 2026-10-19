package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func newChainOperationTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := OpenSQLite("file:chain_ops_" + t.Name() + "?mode=memory&cache=shared")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func seedChainOperationRegistry(t *testing.T, store *Store, slug string) Registry {
	t.Helper()
	ctx := context.Background()
	owner, err := store.CreateUser(ctx, slug+"-owner@example.test", "hash")
	if err != nil {
		t.Fatalf("create owner: %v", err)
	}
	reg, err := store.CreateRegistry(ctx, Registry{
		Slug:             slug,
		Host:             slug + ".example.test",
		ENSName:          slug + ".eth",
		OwnerUserID:      owner.ID,
		FeedOwnerAddress: "0xfeed",
	}, nil, nil)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	return reg
}

func testOperationHash(nonce uint64) string {
	return common.HexToHash(fmt.Sprintf("0x%064x", nonce+1)).Hex()
}

func TestReserveChainOperationEnforcesOneActivePerRegistry(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "oneactive")
	other := seedChainOperationRegistry(t, store, "oneactive-other")

	op, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindBuy, ChainOperationStepApprove)
	if err != nil {
		t.Fatalf("reserve first operation: %v", err)
	}
	if op.Status != ChainOperationStatusReserved || op.Nonce != nil || op.RawTransaction != nil || op.TransactionHash != nil {
		t.Fatalf("reserved operation must carry no signed material: %+v", op)
	}

	if _, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindTopUp, ChainOperationStepApprove); !errors.Is(err, ErrChainOperationActive) {
		t.Fatalf("second active operation must be refused, got %v", err)
	}

	if _, err := store.ReserveChainOperation(ctx, other.ID, ChainOperationKindTopUp, ChainOperationStepApprove); err != nil {
		t.Fatalf("another registry must be able to reserve independently: %v", err)
	}

	if _, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		return []byte("raw-approve"), testOperationHash(nonce), nil
	}); err != nil {
		t.Fatalf("sign first operation: %v", err)
	}
	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
		t.Fatalf("broadcast first operation: %v", err)
	}
	if _, err := store.CompleteChainOperation(ctx, op.ID, 1, 7, []byte("receipt"), ""); err != nil {
		t.Fatalf("complete first operation: %v", err)
	}

	next, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindBuy, ChainOperationStepCreate)
	if err != nil {
		t.Fatalf("reserve after terminal operation: %v", err)
	}
	if next.ID == op.ID {
		t.Fatal("a new terminal step must reserve a new row")
	}
}

func TestChainOperationLegalTransitionsAndImmutableSignedMaterial(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "transitions")

	op, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindBuy, ChainOperationStepApprove)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}

	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); !errors.Is(err, ErrChainOperationTransition) {
		t.Fatalf("reserved operation must not broadcast, got %v", err)
	}
	if _, err := store.CompleteChainOperation(ctx, op.ID, 1, 1, []byte("receipt"), ""); !errors.Is(err, ErrChainOperationTransition) {
		t.Fatalf("reserved operation must not complete, got %v", err)
	}

	signed, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		return []byte("raw-one"), testOperationHash(nonce), nil
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	if signed.Status != ChainOperationStatusSigned || signed.Nonce == nil || *signed.Nonce != 0 ||
		string(signed.RawTransaction) != "raw-one" || signed.TransactionHash == nil {
		t.Fatalf("unexpected signed operation: %+v", signed)
	}

	if _, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		t.Fatalf("signer must not run a second time, nonce %d", nonce)
		return nil, "", nil
	}); !errors.Is(err, ErrChainOperationTransition) {
		t.Fatalf("signed operation must be immutable, got %v", err)
	}

	got, err := store.GetChainOperation(ctx, op.ID)
	if err != nil {
		t.Fatalf("get after immutable refusal: %v", err)
	}
	if string(got.RawTransaction) != "raw-one" || got.TransactionHash == nil || *got.TransactionHash != testOperationHash(0) {
		t.Fatalf("signed bytes/hash/nonce must not change after refusal: %+v", got)
	}

	if _, err := store.CompleteChainOperation(ctx, op.ID, 1, 9, []byte("too-early"), ""); !errors.Is(err, ErrChainOperationTransition) {
		t.Fatalf("signed operation must not complete before broadcast, got %v", err)
	}

	broadcast, err := store.MarkChainOperationBroadcast(ctx, op.ID)
	if err != nil {
		t.Fatalf("mark broadcast: %v", err)
	}
	if broadcast.Status != ChainOperationStatusBroadcast {
		t.Fatalf("expected broadcast status, got %+v", broadcast)
	}
	if replay, err := store.MarkChainOperationBroadcast(ctx, op.ID); err != nil || replay.Status != ChainOperationStatusBroadcast {
		t.Fatalf("broadcast transition must be idempotent, got %+v err=%v", replay, err)
	}

	completed, err := store.CompleteChainOperation(ctx, op.ID, 1, 9, []byte("receipt"), "")
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if completed.Status != ChainOperationStatusConfirmed || completed.ReceiptStatus == nil || *completed.ReceiptStatus != 1 ||
		completed.ReceiptBlockNumber == nil || *completed.ReceiptBlockNumber != 9 {
		t.Fatalf("unexpected confirmed operation: %+v", completed)
	}
	if completed.Retryable {
		t.Fatal("confirmed operations are never retryable")
	}

	if _, err := store.SignReservedChainOperation(ctx, op.ID, func(uint64) ([]byte, string, error) {
		t.Fatal("terminal operation must never be signed again")
		return nil, "", nil
	}); !errors.Is(err, ErrChainOperationTerminal) {
		t.Fatalf("terminal operation must refuse signing, got %v", err)
	}
	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); !errors.Is(err, ErrChainOperationTerminal) {
		t.Fatalf("terminal operation must refuse broadcast, got %v", err)
	}
}

func TestChainOperationNonceAllocationIsSerialized(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "nonces")

	for want := uint64(0); want < 4; want++ {
		op, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindTopUp, ChainOperationStepApprove)
		if err != nil {
			t.Fatalf("reserve nonce %d: %v", want, err)
		}

		var callbacks int
		var mu sync.Mutex
		var wg sync.WaitGroup
		var successes, transitions int
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
					mu.Lock()
					callbacks++
					mu.Unlock()
					if nonce != want {
						return nil, "", fmt.Errorf("allocated nonce %d, want %d", nonce, want)
					}
					return []byte(fmt.Sprintf("raw-%d", nonce)), testOperationHash(nonce), nil
				})
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					successes++
				case errors.Is(err, ErrChainOperationTransition):
					transitions++
				default:
					t.Errorf("unexpected signing error: %v", err)
				}
			}()
		}
		wg.Wait()
		if successes != 1 || transitions != 11 || callbacks != 1 {
			t.Fatalf("nonce %d: successes=%d transitions=%d signer callbacks=%d", want, successes, transitions, callbacks)
		}

		signed, err := store.GetChainOperation(ctx, op.ID)
		if err != nil {
			t.Fatalf("get signed nonce %d: %v", want, err)
		}
		if signed.Nonce == nil || *signed.Nonce != int64(want) {
			t.Fatalf("persisted nonce = %v, want %d", signed.Nonce, want)
		}
		if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
			t.Fatalf("broadcast nonce %d: %v", want, err)
		}
		if _, err := store.CompleteChainOperation(ctx, op.ID, 1, int64(want+1), []byte("receipt"), ""); err != nil {
			t.Fatalf("complete nonce %d: %v", want, err)
		}
	}
}

func TestConcurrentBuyAndTopUpAttemptsReserveExactlyOneOperation(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "concurrent")

	const attempts = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	var successes int
	var active int
	for i := 0; i < attempts; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			var kind, step string
			if i%2 == 0 {
				kind, step = ChainOperationKindBuy, ChainOperationStepApprove
			} else {
				kind, step = ChainOperationKindTopUp, ChainOperationStepApprove
			}
			_, err := store.ReserveChainOperation(ctx, reg.ID, kind, step)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrChainOperationActive):
				active++
			default:
				t.Errorf("unexpected reserve error: %v", err)
			}
		}()
	}
	wg.Wait()
	if successes != 1 || active != attempts-1 {
		t.Fatalf("successes=%d active=%d, want 1/%d", successes, active, attempts-1)
	}
}

func TestChainOperationSuccessCompletionReplayIsIdempotent(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "success-replay")

	op, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindBuy, ChainOperationStepApprove)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		return []byte("raw-success"), testOperationHash(nonce), nil
	}); err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if _, err := store.CompleteChainOperation(ctx, op.ID, 1, 21, []byte("receipt"), ""); err != nil {
		t.Fatalf("complete: %v", err)
	}
	replay, err := store.CompleteChainOperation(ctx, op.ID, 1, 21, []byte("receipt"), "")
	if err != nil {
		t.Fatalf("identical success replay: %v", err)
	}
	if replay.Status != ChainOperationStatusConfirmed {
		t.Fatalf("success replay must stay confirmed: %+v", replay)
	}
	if _, err := store.CompleteChainOperation(ctx, op.ID, 0, 21, []byte("receipt"), "chain transaction reverted"); !errors.Is(err, ErrChainOperationReceiptConflict) {
		t.Fatalf("conflicting success replay must be refused, got %v", err)
	}
}

func TestChainOperationRevertIsTerminalWithBoundedReason(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "revert")

	op, err := store.ReserveChainOperation(ctx, reg.ID, ChainOperationKindTopUp, ChainOperationStepTopUp)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		return []byte("raw-revert"), testOperationHash(nonce), nil
	}); err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
		t.Fatalf("broadcast: %v", err)
	}

	reason := "chain transaction reverted"
	failed, err := store.CompleteChainOperation(ctx, op.ID, 0, 12, []byte("receipt"), reason)
	if err != nil {
		t.Fatalf("complete revert: %v", err)
	}
	if failed.Status != ChainOperationStatusFailed || failed.Retryable {
		t.Fatalf("revert must be terminal and not retryable: %+v", failed)
	}
	if failed.FailureReason == nil || *failed.FailureReason != reason {
		t.Fatalf("unexpected bounded reason: %+v", failed.FailureReason)
	}

	if replay, err := store.CompleteChainOperation(ctx, op.ID, 0, 12, []byte("receipt"), reason); err != nil || replay.Status != ChainOperationStatusFailed {
		t.Fatalf("identical completion replay must be idempotent, got %+v err=%v", replay, err)
	}
	if _, err := store.CompleteChainOperation(ctx, op.ID, 1, 12, []byte("other"), ""); !errors.Is(err, ErrChainOperationReceiptConflict) {
		t.Fatalf("conflicting completion must be refused, got %v", err)
	}
	if _, err := store.MarkChainOperationBroadcast(ctx, op.ID); !errors.Is(err, ErrChainOperationTerminal) {
		t.Fatalf("terminal failure must refuse broadcast, got %v", err)
	}
}

func TestChainOperationRejectsInvalidKindStepAgreement(t *testing.T) {
	store := newChainOperationTestStore(t)
	ctx := context.Background()
	reg := seedChainOperationRegistry(t, store, "invalid")

	cases := []struct{ kind, step string }{
		{ChainOperationKindBuy, ChainOperationStepTopUp},
		{ChainOperationKindTopUp, ChainOperationStepCreate},
		{ChainOperationKindBuy, "unknown"},
		{"unknown", ChainOperationStepApprove},
	}
	for _, tc := range cases {
		if _, err := store.ReserveChainOperation(ctx, reg.ID, tc.kind, tc.step); !errors.Is(err, ErrChainOperationInvalid) {
			t.Fatalf("reserve(%q,%q) = %v, want invalid", tc.kind, tc.step, err)
		}
	}
}
