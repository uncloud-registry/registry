package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/uncloud-registry/registry/internal/auth"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
)

func TestLifecycleCreateGasEstimate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		estimate    uint64
		estimateErr error
		wantFailure string
	}{
		{"sent limit", 30_001, nil, ""},
		{"budget", 50_000, nil, lifecycleGasBudgetExceededReason},
		{"estimate error", 0, errors.New("estimate reverted"), lifecycleGasEstimateFailedReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLifecycleHarness(t)
			reg := h.create(t, "estimate-"+strings.ReplaceAll(tc.name, " ", "-"))
			h.network.estimateValue, h.network.estimateErr = tc.estimate, tc.estimateErr
			if err := h.worker.RunOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			if h.txs.approveCalls != 1 || h.network.estimateCalls != 1 {
				t.Fatalf("approve=%d estimates=%d", h.txs.approveCalls, h.network.estimateCalls)
			}
			if h.network.estimateFrom != common.HexToAddress(reg.FeedOwnerAddress) || h.network.estimateTo != testPostageContract {
				t.Fatal("estimate address mismatch")
			}
			if tc.wantFailure != "" {
				got := h.registry(t, reg.ID)
				if got.ProvisioningState != LifecycleStateFailed || !got.Retryable || got.FailureReason == nil || !strings.Contains(*got.FailureReason, tc.wantFailure) || h.txs.createCalls != 0 {
					t.Fatalf("failure=%+v create calls=%d", got, h.txs.createCalls)
				}
				view, _, err := h.service.registryLifecycle(t.Context(), got)
				if err != nil || view.FailureReason == nil || *view.FailureReason != tc.wantFailure {
					t.Fatalf("lifecycle view=%+v err=%v", view, err)
				}
				return
			}
			req := h.txs.createReqs[0]
			data, err := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
			if err != nil || !bytes.Equal(h.network.estimateData, data) || req.GasLimit != 33_002 {
				t.Fatalf("calldata/limit mismatch: limit=%d err=%v", req.GasLimit, err)
			}
		})
	}
}

func TestV1StorageGasFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		estimate uint64
		err      error
	}{
		{"estimate failure", 0, errors.New("rpc secret")},
		{"over budget", 1_000_000, nil},
	} {
		t.Run("topUp/"+tc.name, func(t *testing.T) {
			service, h, batch, _, _ := storageTopUpHarness(t)
			h.network.estimateValue, h.network.estimateErr = tc.estimate, tc.err
			tokens := newTestSessionManager(t)
			service.Tokens = tokens
			session, err := tokens.Issue("user:"+strconv.FormatInt(h.reg.OwnerUserID, 10), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			api := &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: h.store, tokens: tokens}
			path := "/api/v1/registries/" + strconv.FormatInt(h.reg.ID, 10) + "/stamps/" + hex.EncodeToString(batch[:]) + "/topup"
			status, body := api.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: api.csrf(t, session), body: `{"days":30}`})
			if status != http.StatusServiceUnavailable || h.txs.topUpCalls != 0 || strings.Contains(fmt.Sprint(body), "rpc secret") {
				t.Fatalf("status=%d body=%v broadcasts=%d", status, body, h.txs.topUpCalls)
			}
			assertV1Error(t, body, "chain_unavailable", true)
		})
		t.Run("repository/"+tc.name, func(t *testing.T) {
			service, h, _, _, _, _ := storageRepoHarness(t)
			h.network.estimateValue, h.network.estimateErr = tc.estimate, tc.err
			tokens := newTestSessionManager(t)
			service.Tokens = tokens
			session, err := tokens.Issue("user:"+strconv.FormatInt(h.reg.OwnerUserID, 10), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			api := &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: h.store, tokens: tokens}
			path := "/api/v1/registries/" + strconv.FormatInt(h.reg.ID, 10) + "/repos"
			status, body := api.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: api.csrf(t, session), body: `{"name":"gas-test","mode":"dedicated","sizeBytes":1048576,"durationDays":30,"redundancy":"none"}`})
			if status != http.StatusServiceUnavailable || h.txs.createCalls != 0 || strings.Contains(fmt.Sprint(body), "rpc secret") {
				t.Fatalf("status=%d body=%v broadcasts=%d", status, body, h.txs.createCalls)
			}
			assertV1Error(t, body, "chain_unavailable", true)
		})
	}
}

func TestStorageTopUpGasEstimate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		estimate    uint64
		estimateErr error
		failure     string
	}{
		{"sent limit", 15_001, nil, ""}, {"budget", 22_000, nil, "exceeds quoted budget"}, {"estimate error", 0, errors.New("estimate reverted"), "estimate reverted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, batch, _, _ := storageTopUpHarness(t)
			h.network.estimateValue, h.network.estimateErr = tc.estimate, tc.estimateErr
			_, err := svc.StartTopUp(context.Background(), h.reg.OwnerUserID, h.reg.ID, hex.EncodeToString(batch[:]), TopUpStartRequest{Days: 30})
			if tc.failure != "" {
				if err == nil || !strings.Contains(err.Error(), tc.failure) || h.txs.topUpCalls != 0 {
					t.Fatalf("error=%v topup=%d", err, h.txs.topUpCalls)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				req := h.txs.topUpReqs[0]
				data, e := chainpkg.EncodeTopUp(req.BatchID, req.AmountPerChunk)
				if e != nil || !bytes.Equal(data, h.network.estimateData) || req.GasLimit != 16_502 {
					t.Fatalf("calldata/limit mismatch: limit=%d err=%v", req.GasLimit, e)
				}
			}
			if h.network.estimateCalls != 1 || h.network.estimateFrom != common.HexToAddress(h.reg.FeedOwnerAddress) || h.network.estimateTo != testPostageContract {
				t.Fatal("estimate call mismatch")
			}
		})
	}
}

func TestRepositoryCreateGasEstimate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		estimate    uint64
		estimateErr error
		failure     string
	}{
		{"sent limit", 30_001, nil, ""}, {"budget", 50_000, nil, "exceeds quoted budget"}, {"estimate error", 0, errors.New("estimate reverted"), "estimate reverted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, _, _, _, _ := storageRepoHarness(t)
			h.decoder.created = chainpkg.BatchCreated{BatchID: testBatchID("estimate-repository"), Owner: common.HexToAddress(h.reg.FeedOwnerAddress), Depth: 20, BucketDepth: chainpkg.BucketDepth, Immutable: true}
			h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			h.network.estimateValue, h.network.estimateErr = tc.estimate, tc.estimateErr
			_, err := svc.CreateRepository(context.Background(), h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{Name: "gas-test", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"})
			if tc.failure != "" {
				if err == nil || !strings.Contains(err.Error(), tc.failure) || h.txs.createCalls != 0 {
					t.Fatalf("error=%v create=%d", err, h.txs.createCalls)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				req := h.txs.createReqs[0]
				data, e := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
				if e != nil || !bytes.Equal(data, h.network.estimateData) || req.GasLimit != 33_002 {
					t.Fatalf("calldata/limit mismatch: limit=%d err=%v", req.GasLimit, e)
				}
			}
			if h.network.estimateCalls != 1 || h.network.estimateFrom != common.HexToAddress(h.reg.FeedOwnerAddress) || h.network.estimateTo != testPostageContract {
				t.Fatal("estimate call mismatch")
			}
		})
	}
}

// A signed operation resumes from its durable raw bytes, even if estimation is now unavailable.
func TestTopUpSignedReplaySkipsEstimate(t *testing.T) {
	svc, h, batch, _, _ := storageTopUpHarness(t)
	batchHex := hex.EncodeToString(batch[:])
	h.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call == 2 {
			return chainpkg.ReceiptPending
		}
		return chainpkg.ReceiptSuccess
	}
	_, err := svc.StartTopUp(context.Background(), h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if !errors.Is(err, ErrChainTransactionPending) {
		t.Fatalf("first topUp error = %v, want pending", err)
	}
	if h.txs.topUpCalls != 1 {
		t.Fatalf("topup calls=%d", h.txs.topUpCalls)
	}
	beforeOp, _, err := h.store.ActiveChainOperation(context.Background(), h.reg.ID)
	if err != nil || len(beforeOp.RawTransaction) == 0 {
		t.Fatalf("signed operation = %+v, err=%v", beforeOp, err)
	}
	raw := append([]byte(nil), beforeOp.RawTransaction...)
	before := h.network.estimateCalls
	h.network.estimateErr = errors.New("estimate must not run")
	h.network.receiptStatusForCall = nil
	_, err = svc.StartTopUp(context.Background(), h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatal(err)
	}
	afterOp, err := h.store.GetChainOperation(context.Background(), beforeOp.ID)
	if err != nil || !bytes.Equal(raw, afterOp.RawTransaction) {
		t.Fatalf("replay changed signed bytes: err=%v", err)
	}
	if h.network.estimateCalls != before || h.txs.topUpCalls != 1 {
		t.Fatalf("replay estimates=%d/%d topup=%d", h.network.estimateCalls, before, h.txs.topUpCalls)
	}
}
