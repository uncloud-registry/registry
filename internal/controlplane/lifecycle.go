package controlplane

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
	"github.com/uncloud-registry/registry/internal/spec"
)

// Registry lifecycle vocabulary. These are the exact migration-22 literals.
const (
	LifecycleStateCreated       = "created"
	LifecycleStateAwaitingFunds = "awaiting_funds"
	LifecycleStateFunded        = "funded"
	LifecycleStateBuying        = "buying"
	LifecycleStatePublishing    = "publishing"
	LifecycleStateReady         = "ready"
	LifecycleStateFailed        = "failed"
)

var (
	ErrLifecycleNotConfigured = errors.New("controlplane: registry lifecycle worker is not configured")
	ErrLifecycleClaimLost     = errors.New("controlplane: registry lifecycle claim was lost")
	ErrLifecycleState         = errors.New("controlplane: illegal registry lifecycle transition")
	ErrLifecyclePurchase      = errors.New("controlplane: registry purchase intent is invalid")
)

const (
	defaultLifecycleLease    = 2 * time.Minute
	defaultLifecycleInterval = 5 * time.Second
	maxLifecycleReasonBytes  = 512
)

// RegistryQuoteInputs are the user-supplied quote inputs persisted on the
// registry. They are never computed amounts and never include secrets.
type RegistryQuoteInputs struct {
	SizeBytes    uint64
	DurationDays uint64
	Redundancy   string
}

// LifecycleClaim is the durable lease over one registry. Token is the exact
// registries.lifecycle_updated_at value written when the lease was acquired;
// every later transition fences on (registry_id, state, token).
type LifecycleClaim struct {
	RegistryID int64
	State      string
	Token      string
}

// LifecycleQuote is a quote plus the executor fee caps derived from the same
// gas-price snapshot.
type LifecycleQuote struct {
	Quote     quote.Quote
	GasFeeCap *big.Int
	GasTipCap *big.Int
}

// LifecycleQuoteSource prices a registry's persisted quote inputs.
type LifecycleQuoteSource interface {
	Quote(ctx context.Context, owner common.Address, inputs RegistryQuoteInputs) (LifecycleQuote, error)
}

// FundingReader reports the owner's BZZ and native balances.
type FundingReader interface {
	Balances(ctx context.Context, owner common.Address) (chainpkg.Balances, error)
}

// CreateLifecycleRegistry inserts a registry in the 'created' state with its
// owner membership and encrypted feed key only. It never creates a batch,
// sets a default batch, or enqueues bootstrap publication: those happen only
// after a confirmed purchase.
func (s *Store) CreateLifecycleRegistry(ctx context.Context, registry Registry, keyCipher *FeedKeyCipher, feedKey []byte, inputs RegistryQuoteInputs) (Registry, error) {
	if keyCipher == nil {
		return Registry{}, errFeedKeyCipherNotConfigured
	}
	if len(feedKey) == 0 {
		return Registry{}, errors.New("create registry: feed key plaintext is required")
	}
	red, ok := quoteRedundancyName(inputs.Redundancy)
	if !ok || inputs.SizeBytes == 0 || inputs.DurationDays == 0 {
		return Registry{}, ErrLifecyclePurchase
	}
	registry.ProvisioningState = LifecycleStateCreated
	registry.DefaultStampBatchID = ""
	size := int64(inputs.SizeBytes)
	duration := int64(inputs.DurationDays)
	if size <= 0 || duration <= 0 {
		return Registry{}, ErrLifecyclePurchase
	}

	var created Registry
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		now := time.Now().UTC()
		nowText := now.Format(time.RFC3339)
		result, err := c.ExecContext(ctx, `insert into registries
			(slug, host, ens_name, owner_user_id, feed_owner_address, encrypted_feed_private_key,
			 default_stamp_batch_id, anonymous_pull, provisioning_state, quote_size_bytes,
			 quote_duration_days, quote_redundancy, quote_snapshot_json, created_at)
			values (?, ?, ?, ?, ?, '', '', ?, ?, ?, ?, ?, ?, ?)`,
			registry.Slug, registry.Host, registry.ENSName, registry.OwnerUserID,
			registry.FeedOwnerAddress, boolToInt(registry.AnonymousPull), registry.ProvisioningState,
			size, duration, red, nullableQuoteSnapshot(registry.QuoteSnapshotJSON), nowText)
		if err != nil {
			return fmt.Errorf("create registry: %w", err)
		}
		id, _ := result.LastInsertId()

		enc, err := keyCipher.Encrypt(id, registry.FeedOwnerAddress, feedKey)
		if err != nil {
			return err
		}
		if _, err := c.ExecContext(ctx, `update registries set feed_key_ciphertext = ?, feed_key_nonce = ?, feed_key_version = ? where id = ?`,
			enc.Ciphertext, enc.Nonce, enc.KeyVersion, id); err != nil {
			return err
		}
		if _, err := c.ExecContext(ctx, `insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at) values (?, ?, ?, ?, ?, ?)`,
			id, registry.OwnerUserID, RoleAdmin, 1, 1, nowText); err != nil {
			return err
		}

		created = registry
		created.ID = id
		created.FeedKey = enc
		created.FeedKeySet = true
		created.QuoteSizeBytes = &size
		created.QuoteDurationDays = &duration
		created.QuoteRedundancy = &red
		created.CreatedAt = now
		return nil
	})
	if err != nil {
		return Registry{}, err
	}
	return created, nil
}

func nullableQuoteSnapshot(snapshot []byte) any {
	if len(snapshot) == 0 {
		return nil
	}
	return string(snapshot)
}

// ClaimLifecycleRegistry leases one non-ready registry whose lease is null or
// expired. The conditional update is the only writer of the token, so two
// workers (or processes) can never own the same state.
func (s *Store) ClaimLifecycleRegistry(ctx context.Context, now time.Time, lease time.Duration) (LifecycleClaim, bool, error) {
	if lease <= 0 {
		return LifecycleClaim{}, false, ErrLifecycleNotConfigured
	}
	threshold := now.Add(-lease).UTC().Format(time.RFC3339Nano)
	token := now.UTC().Format(time.RFC3339Nano)
	var claim LifecycleClaim
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var id int64
		var state string
		err := c.QueryRowContext(ctx, `select id, provisioning_state from registries
			where provisioning_state not in (?, ?)
			  and (lifecycle_updated_at is null or julianday(lifecycle_updated_at) <= julianday(?))
			order by coalesce(julianday(lifecycle_updated_at), 0), id
			limit 1`, LifecycleStateReady, LifecycleStateFailed, threshold).Scan(&id, &state)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update registries set lifecycle_updated_at = ?
			where id = ? and provisioning_state = ?
			  and (lifecycle_updated_at is null or julianday(lifecycle_updated_at) <= julianday(?))`,
			token, id, state, threshold)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return nil
		}
		claim = LifecycleClaim{RegistryID: id, State: state, Token: token}
		return nil
	})
	if err != nil {
		return LifecycleClaim{}, false, err
	}
	return claim, claim.RegistryID != 0, nil
}

// ReleaseLifecycleClaim returns the lease to the pool. A stale worker whose
// token was already reclaimed fails closed with ErrLifecycleClaimLost.
func (s *Store) ReleaseLifecycleClaim(ctx context.Context, claim LifecycleClaim, now time.Time) error {
	res, err := s.DB.ExecContext(ctx, `update registries set lifecycle_updated_at = ?
		where id = ? and lifecycle_updated_at = ?`, now.UTC().Format(time.RFC3339Nano), claim.RegistryID, claim.Token)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLifecycleClaimLost
	}
	return nil
}

// TransitionRegistryLifecycle advances one exact forward edge under the claim.
func (s *Store) TransitionRegistryLifecycle(ctx context.Context, claim LifecycleClaim, from, to string) error {
	if !legalLifecycleTransition(from, to) {
		return ErrLifecycleState
	}
	res, err := s.DB.ExecContext(ctx, `update registries set provisioning_state = ?
		where id = ? and provisioning_state = ? and lifecycle_updated_at = ?`,
		to, claim.RegistryID, from, claim.Token)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLifecycleClaimLost
	}
	return nil
}

// FailRegistryLifecycle projects a terminal failure with a bounded, data-free
// reason and the state a safe retry would start from.
func (s *Store) FailRegistryLifecycle(ctx context.Context, claim LifecycleClaim, from, reason string, retryable bool) error {
	if !legalRetryState(from) {
		return ErrLifecycleState
	}
	if reason == "" {
		reason = "registry lifecycle failed"
	}
	if len(reason) > maxLifecycleReasonBytes {
		reason = reason[:maxLifecycleReasonBytes]
	}
	res, err := s.DB.ExecContext(ctx, `update registries
		set provisioning_state = ?, failure_reason = ?, retry_from_state = ?, retryable = ?
		where id = ? and provisioning_state = ? and lifecycle_updated_at = ?`,
		LifecycleStateFailed, reason, from, boolToInt(retryable), claim.RegistryID, from, claim.Token)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLifecycleClaimLost
	}
	return nil
}

// RetryRegistryLifecycle re-enters a failed registry at its recorded retry
// source. Any frozen purchase intent is preserved so a retry cannot buy a
// second batch for the same registry identity.
func (s *Store) RetryRegistryLifecycle(ctx context.Context, registryID int64) error {
	now := time.Now().UTC()
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var reg Registry
		if err := scanRegistryRow(c.QueryRowContext(ctx, `select `+registryColumns+` from registries where id = ?`, registryID), &reg); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrLifecycleState
			}
			return err
		}
		if reg.ProvisioningState != LifecycleStateFailed || !reg.Retryable || reg.RetryFromState == nil {
			return ErrLifecycleState
		}
		retryFrom := *reg.RetryFromState
		replacementAuthorized := 0
		if retryFrom == LifecycleStateBuying {
			var failedStep string
			err := c.QueryRowContext(ctx, `select step from chain_operations
				where registry_id = ? and kind = ? and status = ?
				order by id desc limit 1`, registryID, ChainOperationKindBuy, ChainOperationStatusFailed).Scan(&failedStep)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil && (failedStep == ChainOperationStepApprove || failedStep == ChainOperationStepCreate) {
				replacementAuthorized = 1
			}
		}
		token := ""
		if reg.LifecycleUpdatedAt != nil {
			token = reg.LifecycleUpdatedAt.UTC().Format(time.RFC3339Nano)
		}
		res, err := c.ExecContext(ctx, `update registries
			set provisioning_state = ?, failure_reason = null,
				retry_from_state = null, retryable = 0, lifecycle_updated_at = null,
				replacement_authorized = ?
			where id = ? and provisioning_state = ? and retryable = 1 and retry_from_state = ? and coalesce(lifecycle_updated_at, '') = ?`,
			retryFrom, replacementAuthorized, registryID, LifecycleStateFailed, retryFrom, token)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrLifecycleClaimLost
		}
		reg.ProvisioningState = retryFrom
		reg.FailureReason = nil
		reg.RetryFromState = nil
		reg.Retryable = false
		reg.ReplacementAuthorized = replacementAuthorized == 1
		reg.LifecycleUpdatedAt = nil
		if retryFrom != LifecycleStatePublishing {
			return nil
		}
		if err := ensureBootstrapWork(ctx, c, &reg, now); err != nil {
			return err
		}
		nowNanos := timeToNanos(now)
		_, err = c.ExecContext(ctx, `update registry_publication_jobs
			set state = ?, attempts = 0, next_attempt_at = ?, claimed_until = null,
				claimed_by = '', last_error = '', feed_ref = '', completed_at = null
			where registry_id = ? and state <> ? and kind in (?, ?, ?)`,
			PublicationStatePending, nowNanos, registryID, PublicationStateSucceeded,
			PublicationKindAuth, PublicationKindStamp, PublicationKindRepoIndex)
		return err
	})
}

// CommitPurchasedBatch performs the single local commit boundary after a
// verified create receipt: stamp_batches, the default batch, publishing state,
// and bootstrap outbox work. It is idempotent for an already-publishing row
// with the same batch.
func (s *Store) CommitPurchasedBatch(ctx context.Context, claim LifecycleClaim, created *chainpkg.BatchCreated, now time.Time) (Registry, error) {
	if created == nil || created.BatchID == ([32]byte{}) || created.Depth < 17 || created.Depth > 40 ||
		created.BucketDepth != chainpkg.BucketDepth || !created.Immutable {
		return Registry{}, ErrLifecyclePurchase
	}
	var committed Registry
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var reg Registry
		if err := scanRegistryRow(c.QueryRowContext(ctx, `select `+registryColumns+` from registries where id = ?`, claim.RegistryID), &reg); err != nil {
			return err
		}
		if !common.IsHexAddress(reg.FeedOwnerAddress) || common.HexToAddress(reg.FeedOwnerAddress) != created.Owner {
			return ErrLifecyclePurchase
		}
		batchHex := hex.EncodeToString(created.BatchID[:])
		alreadyCommitted := reg.ProvisioningState == LifecycleStatePublishing &&
			reg.DefaultStampBatchID == batchHex
		if !alreadyCommitted {
			if reg.ProvisioningState != LifecycleStateBuying {
				return ErrLifecycleState
			}
			token := ""
			if reg.LifecycleUpdatedAt != nil {
				token = reg.LifecycleUpdatedAt.UTC().Format(time.RFC3339Nano)
			}
			if token != claim.Token {
				return ErrLifecycleClaimLost
			}
			if err := ensureStampBatchRow(ctx, c, claim.RegistryID, created, now); err != nil {
				return err
			}
			reg.DefaultStampBatchID = batchHex
			reg.ProvisioningState = LifecycleStatePublishing
			res, err := c.ExecContext(ctx, `update registries set provisioning_state = ?, default_stamp_batch_id = ?
				where id = ? and provisioning_state = ? and lifecycle_updated_at = ?`,
				LifecycleStatePublishing, batchHex, claim.RegistryID, LifecycleStateBuying, claim.Token)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n != 1 {
				return ErrLifecycleClaimLost
			}
		}
		if err := ensureBootstrapWork(ctx, c, &reg, now); err != nil {
			return err
		}
		committed = reg
		return nil
	})
	if err != nil {
		return Registry{}, err
	}
	return committed, nil
}

func ensureStampBatchRow(ctx context.Context, q execQuerier, registryID int64, created *chainpkg.BatchCreated, now time.Time) error {
	var gotRegistry int64
	var depth, bucket, imm int
	err := q.QueryRowContext(ctx, `select registry_id, depth, bucket_depth, immutable from stamp_batches where batch_id = ?`,
		created.BatchID[:]).Scan(&gotRegistry, &depth, &bucket, &imm)
	if err == nil {
		if gotRegistry != registryID || depth != int(created.Depth) || bucket != int(created.BucketDepth) || imm != 1 {
			return ErrLifecyclePurchase
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = q.ExecContext(ctx, `insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, created_at)
		values (?, ?, ?, ?, 1, ?)`,
		created.BatchID[:], registryID, created.Depth, created.BucketDepth, now.UTC().Format(time.RFC3339))
	return err
}

func ensureBootstrapWork(ctx context.Context, q execQuerier, reg *Registry, now time.Time) error {
	subjects, err := listMembershipSubjectsTx(ctx, q, reg.ID)
	if err != nil {
		return err
	}
	authPayload, err := canonicalJSON(buildAuthPolicyDocument(*reg, subjects))
	if err != nil {
		return err
	}
	stampPayload, err := canonicalJSON(buildStampPolicyDocument(*reg, subjects))
	if err != nil {
		return err
	}
	repoIndexPayload, err := (spec.RepoIndexDocument{
		Version: 1, Registry: reg.Host, Repos: map[string]spec.RepoIndexEntry{},
	}).Encode()
	if err != nil {
		return err
	}
	nowNanos := timeToNanos(now.UTC())
	for _, j := range []struct {
		kind    string
		payload []byte
	}{
		{PublicationKindAuth, authPayload},
		{PublicationKindStamp, stampPayload},
		{PublicationKindRepoIndex, repoIndexPayload},
	} {
		if _, err := q.ExecContext(ctx, `insert or ignore into registry_publication_jobs
			(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
			values (?, ?, ?, ?, 0, ?, ?)`,
			reg.ID, j.kind, PublicationStatePending, string(j.payload), nowNanos, nowNanos); err != nil {
			return err
		}
	}
	return nil
}

// LifecycleWorker drives a registry from created to publishing. It never
// publishes policy or marks a registry ready; that remains the reconciler's
// verified outbox work.
type LifecycleWorker struct {
	Store           *Store
	Executor        *ChainExecutor
	Quotes          LifecycleQuoteSource
	Funding         FundingReader
	BZZToken        common.Address
	PostageContract common.Address
	Lease           time.Duration
	Interval        time.Duration
	Now             func() time.Time
}

// LifecycleWorkerConfig is the bounded worker timing configuration.
type LifecycleWorkerConfig struct {
	Lease    time.Duration
	Interval time.Duration
}

func NewLifecycleWorker(store *Store, executor *ChainExecutor, quotes LifecycleQuoteSource, funding FundingReader, cfg LifecycleWorkerConfig) (*LifecycleWorker, error) {
	if store == nil || executor == nil || isNilDependency(quotes) || isNilDependency(funding) {
		return nil, ErrLifecycleNotConfigured
	}
	if cfg.Lease == 0 {
		cfg.Lease = defaultLifecycleLease
	}
	if cfg.Interval == 0 {
		cfg.Interval = defaultLifecycleInterval
	}
	if cfg.Lease < 0 || cfg.Interval < 0 {
		return nil, ErrLifecycleNotConfigured
	}
	return &LifecycleWorker{
		Store:           store,
		Executor:        executor,
		Quotes:          quotes,
		Funding:         funding,
		BZZToken:        executor.bzzToken,
		PostageContract: executor.postageContract,
		Lease:           cfg.Lease,
		Interval:        cfg.Interval,
		Now:             func() time.Time { return time.Now().UTC() },
	}, nil
}

// RunOnce claims and advances at most one registry. Transient external
// failures release the claim without changing the lifecycle state; permanent
// chain failures project a terminal failure.
func (w *LifecycleWorker) RunOnce(ctx context.Context) error {
	now := w.now()
	claim, ok, err := w.Store.ClaimLifecycleRegistry(ctx, now, w.Lease)
	if err != nil || !ok {
		return err
	}
	return w.processClaim(ctx, claim)
}

func (w *LifecycleWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.Interval)
	defer ticker.Stop()
	for {
		if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
			log.Printf("registry lifecycle worker: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (w *LifecycleWorker) processClaim(ctx context.Context, claim LifecycleClaim) error {
	for steps := 0; steps < 8; steps++ {
		reg, err := w.Store.FindRegistryByID(ctx, claim.RegistryID)
		if err != nil {
			return err
		}
		if reg.ProvisioningState != claim.State {
			return w.release(ctx, claim)
		}
		switch claim.State {
		case LifecycleStateCreated:
			if err := w.Store.TransitionRegistryLifecycle(ctx, claim, LifecycleStateCreated, LifecycleStateAwaitingFunds); err != nil {
				return w.softErr(err)
			}
			claim.State = LifecycleStateAwaitingFunds
		case LifecycleStateAwaitingFunds:
			funded, err := w.ensureFunded(ctx, claim, reg)
			if err != nil {
				return err
			}
			if !funded {
				return w.release(ctx, claim)
			}
			claim.State = LifecycleStateFunded
		case LifecycleStateFunded:
			if err := w.Store.TransitionRegistryLifecycle(ctx, claim, LifecycleStateFunded, LifecycleStateBuying); err != nil {
				return w.softErr(err)
			}
			claim.State = LifecycleStateBuying
		case LifecycleStateBuying:
			progressed, err := w.purchase(ctx, claim, reg)
			if err != nil {
				return err
			}
			if !progressed {
				return w.release(ctx, claim)
			}
			claim.State = LifecycleStatePublishing
		case LifecycleStatePublishing:
			// Publication completion belongs to the reconciler's verified
			// outbox path; the worker only owns the purchase boundary.
			return w.release(ctx, claim)
		default:
			return w.release(ctx, claim)
		}
	}
	return w.release(ctx, claim)
}

func (w *LifecycleWorker) ensureFunded(ctx context.Context, claim LifecycleClaim, reg Registry) (bool, error) {
	owner, inputs, err := lifecycleOwnerAndInputs(reg)
	if err != nil {
		return false, w.fail(ctx, claim, LifecycleStateAwaitingFunds, "registry quote inputs are invalid", false)
	}
	priced, err := w.Quotes.Quote(ctx, owner, inputs)
	if err != nil {
		log.Printf("registry lifecycle worker: registry %d: quote unavailable: %v", reg.ID, err)
		return false, nil
	}
	balances, err := w.Funding.Balances(ctx, owner)
	if err != nil {
		log.Printf("registry lifecycle worker: registry %d: funding balances unavailable: %v", reg.ID, err)
		return false, nil
	}
	if !fundedForQuote(balances, priced) {
		return false, nil
	}
	if err := w.Store.TransitionRegistryLifecycle(ctx, claim, LifecycleStateAwaitingFunds, LifecycleStateFunded); err != nil {
		return false, w.softErr(err)
	}
	return true, nil
}

func (w *LifecycleWorker) purchase(ctx context.Context, claim LifecycleClaim, reg Registry) (bool, error) {
	if created, ok, err := w.Executor.ConfirmedPurchase(ctx, reg.ID); err != nil {
		return false, w.failChain(ctx, claim, "chain batch purchase failed", err)
	} else if ok {
		return w.commit(ctx, claim, created)
	}

	owner, inputs, err := lifecycleOwnerAndInputs(reg)
	if err != nil {
		return false, w.fail(ctx, claim, LifecycleStateBuying, "registry quote inputs are invalid", false)
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}
	fence := w.chainFence(claim)

	var approved *big.Int
	persistedCreate, hasCreate, err := w.Executor.PersistedCreate(ctx, reg.ID)
	if err != nil {
		return false, w.failChain(ctx, claim, "chain batch purchase failed", err)
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}
	if hasCreate {
		switch persistedCreate.Status {
		case ChainOperationStatusFailed:
			// A failed receipt may have committed immediately before a crash
			// interrupted failChain. Project it before allowing any replacement;
			// only RetryRegistryLifecycle sets the one-shot authorization.
			if !reg.ReplacementAuthorized {
				return false, w.fail(ctx, claim, LifecycleStateBuying, "chain batch purchase failed", true)
			}
			hasCreate = false
		default:
			if !w.claimStillValid(ctx, claim) {
				return false, nil
			}
			_, created, err := w.Executor.ExecuteCreateBatchFenced(ctx, reg.ID, persistedCreate.Request, fence)
			if err != nil {
				return false, w.failChain(ctx, claim, "chain batch purchase failed", err)
			}
			return w.finishPurchase(ctx, claim, created)
		}
	}

	persistedApprove, hasApprove, err := w.Executor.PersistedApprove(ctx, reg.ID)
	if err != nil {
		return false, w.failChain(ctx, claim, "chain approval failed", err)
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}
	if hasApprove {
		switch persistedApprove.Status {
		case ChainOperationStatusFailed:
			if !reg.ReplacementAuthorized {
				return false, w.fail(ctx, claim, LifecycleStateBuying, "chain approval failed", true)
			}
			hasApprove = false
		case ChainOperationStatusConfirmed:
			approved = persistedApprove.Amount
		default:
			if !w.claimStillValid(ctx, claim) {
				return false, nil
			}
			if _, err := w.Executor.ExecuteApproveFenced(ctx, reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender:   persistedApprove.Spender,
				Amount:    persistedApprove.Amount,
				GasLimit:  persistedApprove.GasLimit,
				GasFeeCap: persistedApprove.GasFeeCap,
				GasTipCap: persistedApprove.GasTipCap,
			}, fence); err != nil {
				return false, w.failChain(ctx, claim, "chain approval failed", err)
			}
			approved = persistedApprove.Amount
		}
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}

	priced, err := w.Quotes.Quote(ctx, owner, inputs)
	if err != nil {
		log.Printf("registry lifecycle worker: registry %d: quote unavailable: %v", reg.ID, err)
		return false, nil
	}
	balances, err := w.Funding.Balances(ctx, owner)
	if err != nil {
		log.Printf("registry lifecycle worker: registry %d: funding balances unavailable: %v", reg.ID, err)
		return false, nil
	}
	if !fundedForQuote(balances, priced) {
		return false, nil
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}

	if approved == nil {
		if _, err := w.Executor.ExecuteApproveFenced(ctx, reg.ID, ChainOperationKindBuy, ApproveRequest{
			Spender:   w.PostageContract,
			Amount:    priced.Quote.TotalBZZ,
			GasLimit:  priced.Quote.ApproveGas,
			GasFeeCap: priced.GasFeeCap,
			GasTipCap: priced.GasTipCap,
		}, fence); err != nil {
			return false, w.failChain(ctx, claim, "chain approval failed", err)
		}
		approved = priced.Quote.TotalBZZ
	}
	if priced.Quote.TotalBZZ.Cmp(approved) > 0 {
		return false, w.fail(ctx, claim, LifecycleStateBuying, "approval is below the refreshed quote", false)
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}

	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return false, err
	}
	createGas, err := w.Executor.EstimateCreateBatchGas(ctx, CreateBatchRequest{
		Owner: owner, InitialBalance: priced.Quote.InitialBalancePerChunk, Depth: priced.Quote.Depth,
		BucketDepth: chainpkg.BucketDepth, BatchNonce: nonce, Immutable: true,
	}, priced.Quote.CreateGas)
	if err != nil {
		log.Printf("registry lifecycle worker: registry %d: createBatch gas estimate failed: %v", reg.ID, err)
		reason := lifecycleGasEstimateFailedReason
		if errors.Is(err, ErrPostageGasBudgetExceeded) {
			reason = lifecycleGasBudgetExceededReason
		}
		return false, w.fail(ctx, claim, LifecycleStateBuying, reason, true)
	}
	_, created, err := w.Executor.ExecuteCreateBatchFenced(ctx, reg.ID, CreateBatchRequest{
		Owner:          owner,
		InitialBalance: priced.Quote.InitialBalancePerChunk,
		Depth:          priced.Quote.Depth,
		BucketDepth:    chainpkg.BucketDepth,
		BatchNonce:     nonce,
		Immutable:      true,
		GasLimit:       createGas,
		GasFeeCap:      priced.GasFeeCap,
		GasTipCap:      priced.GasTipCap,
	}, fence)
	if err != nil {
		return false, w.failChain(ctx, claim, "chain batch purchase failed", err)
	}
	return w.finishPurchase(ctx, claim, created)
}

func (w *LifecycleWorker) finishPurchase(ctx context.Context, claim LifecycleClaim, created *chainpkg.BatchCreated) (bool, error) {
	if created == nil {
		return false, w.fail(ctx, claim, LifecycleStateBuying, "chain batch purchase returned no batch", false)
	}
	if created.Depth < 17 || created.Depth > 40 || created.BucketDepth != chainpkg.BucketDepth || !created.Immutable {
		return false, w.fail(ctx, claim, LifecycleStateBuying, "chain batch did not match the purchase parameters", false)
	}
	if !w.claimStillValid(ctx, claim) {
		return false, nil
	}
	return w.commit(ctx, claim, created)
}

func (w *LifecycleWorker) commit(ctx context.Context, claim LifecycleClaim, created *chainpkg.BatchCreated) (bool, error) {
	if _, err := w.Store.CommitPurchasedBatch(ctx, claim, created, w.now()); err != nil {
		if errors.Is(err, ErrLifecycleClaimLost) {
			return false, nil
		}
		if errors.Is(err, ErrLifecyclePurchase) {
			return false, w.fail(ctx, claim, LifecycleStateBuying, "chain batch purchase failed", false)
		}
		return false, err
	}
	return true, nil
}

func (w *LifecycleWorker) chainFence(claim LifecycleClaim) ChainFence {
	return func(ctx context.Context) error {
		if !w.claimStillValid(ctx, claim) {
			return ErrLifecycleClaimLost
		}
		return nil
	}
}

func (w *LifecycleWorker) claimStillValid(ctx context.Context, claim LifecycleClaim) bool {
	reg, err := w.Store.FindRegistryByID(ctx, claim.RegistryID)
	if err != nil {
		return false
	}
	if reg.ProvisioningState != claim.State || reg.LifecycleUpdatedAt == nil {
		return false
	}
	return reg.LifecycleUpdatedAt.UTC().Format(time.RFC3339Nano) == claim.Token
}

func (w *LifecycleWorker) fail(ctx context.Context, claim LifecycleClaim, from, reason string, retryable bool) error {
	if err := w.Store.FailRegistryLifecycle(ctx, claim, from, reason, retryable); err != nil {
		return w.softErr(err)
	}
	return nil
}

// failChain projects the worker-visible outcome of a chain operation. The
// executor leaves transport, lookup, broadcast, and receipt uncertainty on
// the durable operation row so the exact nonce/raw transaction can be
// reconciled on the next worker pass. Those failures must therefore release
// the lifecycle claim without changing buying. Only a confirmed revert or a
// durable/invariant violation projects a terminal lifecycle failure.
func (w *LifecycleWorker) failChain(ctx context.Context, claim LifecycleClaim, reason string, err error) error {
	if errors.Is(err, ErrLifecycleClaimLost) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	if errors.Is(err, ErrChainTransactionReverted) {
		return w.fail(ctx, claim, LifecycleStateBuying, reason, true)
	}
	if chainFailureTerminal(err) {
		return w.fail(ctx, claim, LifecycleStateBuying, reason, false)
	}
	log.Printf("registry lifecycle worker: registry %d: %s (will retry): %v", claim.RegistryID, reason, err)
	if chainFailureRetryable(err) {
		return w.release(ctx, claim)
	}
	return nil
}

func (w *LifecycleWorker) release(ctx context.Context, claim LifecycleClaim) error {
	if err := w.Store.ReleaseLifecycleClaim(ctx, claim, w.now()); err != nil {
		return w.softErr(err)
	}
	return nil
}

func (w *LifecycleWorker) softErr(err error) error {
	if errors.Is(err, ErrLifecycleClaimLost) {
		return nil
	}
	return err
}

func (w *LifecycleWorker) now() time.Time {
	if w.Now != nil {
		return w.Now().UTC()
	}
	return time.Now().UTC()
}

func lifecycleOwnerAndInputs(reg Registry) (common.Address, RegistryQuoteInputs, error) {
	if !common.IsHexAddress(reg.FeedOwnerAddress) {
		return common.Address{}, RegistryQuoteInputs{}, ErrLifecyclePurchase
	}
	if reg.QuoteSizeBytes == nil || reg.QuoteDurationDays == nil || reg.QuoteRedundancy == nil {
		return common.Address{}, RegistryQuoteInputs{}, ErrLifecyclePurchase
	}
	if *reg.QuoteSizeBytes <= 0 || *reg.QuoteDurationDays <= 0 {
		return common.Address{}, RegistryQuoteInputs{}, ErrLifecyclePurchase
	}
	return common.HexToAddress(reg.FeedOwnerAddress), RegistryQuoteInputs{
		SizeBytes:    uint64(*reg.QuoteSizeBytes),
		DurationDays: uint64(*reg.QuoteDurationDays),
		Redundancy:   *reg.QuoteRedundancy,
	}, nil
}

func fundedForQuote(balances chainpkg.Balances, priced LifecycleQuote) bool {
	q := priced.Quote
	if balances.BZZ == nil || balances.Native == nil || q.TotalBZZ == nil ||
		priced.GasFeeCap == nil || priced.GasFeeCap.Sign() <= 0 {
		return false
	}
	gas := new(big.Int).SetUint64(q.ApproveGas)
	gas.Add(gas, new(big.Int).SetUint64(q.CreateGas))
	maxNative := new(big.Int).Mul(gas, priced.GasFeeCap)
	if maxNative.Sign() <= 0 {
		return false
	}
	return balances.BZZ.Cmp(q.TotalBZZ) >= 0 && balances.Native.Cmp(maxNative) >= 0
}

func chainFailureTerminal(err error) bool {
	return errors.Is(err, ErrChainTransactionReverted) ||
		errors.Is(err, ErrChainOperationTerminal) ||
		errors.Is(err, ErrChainTransactionInvalid) ||
		errors.Is(err, ErrChainReceiptMismatch) ||
		errors.Is(err, ErrChainBatchEventMismatch) ||
		errors.Is(err, ErrChainOperationInvalid) ||
		errors.Is(err, ErrChainOperationTransition) ||
		errors.Is(err, ErrChainOperationReceiptConflict)
}

func chainFailureRetryable(err error) bool {
	return errors.Is(err, ErrChainTransactionPending) ||
		errors.Is(err, ErrChainBroadcastKnown) ||
		errors.Is(err, ErrChainBroadcastUnderpriced) ||
		errors.Is(err, ErrChainBroadcastUnconfirmed) ||
		errors.Is(err, ErrChainBroadcastFailed) ||
		errors.Is(err, ErrChainSignerFailed) ||
		errors.Is(err, ErrChainLookupFailed) ||
		errors.Is(err, ErrChainReceiptFailed) ||
		errors.Is(err, ErrChainEventFailed) ||
		errors.Is(err, ErrChainExecutorFailed)
}

func legalLifecycleTransition(from, to string) bool {
	switch from {
	case LifecycleStateCreated:
		return to == LifecycleStateAwaitingFunds
	case LifecycleStateAwaitingFunds:
		return to == LifecycleStateFunded
	case LifecycleStateFunded:
		return to == LifecycleStateBuying
	case LifecycleStateBuying:
		return to == LifecycleStatePublishing
	case LifecycleStatePublishing:
		return to == LifecycleStateReady
	}
	return false
}

func legalRetryState(state string) bool {
	switch state {
	case LifecycleStateCreated, LifecycleStateAwaitingFunds, LifecycleStateFunded,
		LifecycleStateBuying, LifecycleStatePublishing:
		return true
	}
	return false
}

func quoteRedundancyName(name string) (string, bool) {
	switch name {
	case "none":
		return "none", true
	case "medium":
		return "medium", true
	}
	return "", false
}

func quoteRedundancyFor(name string) (quote.Redundancy, bool) {
	switch name {
	case "none":
		return quote.RedundancyNone, true
	case "medium":
		return quote.RedundancyMedium, true
	}
	return 0, false
}

const (
	lifecycleGasBudgetExceededReason = "storage purchase needs more gas than the quote allowed"
	lifecycleGasEstimateFailedReason = "storage purchase gas could not be estimated"
)

// createBatchGasLimit and topUpGasLimit are quote-time gas budgets, not sent
// limits. Postage calls are estimated after approval, when the owner has BZZ
// allowance. These budgets cap the signed limit and fund the native gas cost.
const (
	createBatchGasLimit uint64 = 600_000
	topUpGasLimit       uint64 = 350_000
)

// gasLimitWithMargin rounds the estimate and configured margin up to whole gas.
func gasLimitWithMargin(estimate uint64, marginBPS uint32) (uint64, bool) {
	limit := new(big.Int).SetUint64(estimate)
	limit.Mul(limit, big.NewInt(10000+int64(marginBPS)))
	limit.Add(limit, big.NewInt(9999))
	limit.Quo(limit, big.NewInt(10000))
	if !limit.IsUint64() {
		return 0, false
	}
	return limit.Uint64(), true
}

// ChainQuoteSource prices a registry against live chain economics and gas
// estimates. It performs read-only RPC calls and never signs or spends.
type ChainQuoteSource struct {
	Client          *chainpkg.Client
	BZZToken        common.Address
	PostageContract common.Address
	BlockTime       time.Duration
	QuoteTTL        time.Duration
	GasMarginBPS    uint32
}

func NewChainQuoteSource(client *chainpkg.Client, bzzToken, postageContract common.Address, blockTime, quoteTTL time.Duration, gasMarginBPS uint32) *ChainQuoteSource {
	return &ChainQuoteSource{
		Client:          client,
		BZZToken:        bzzToken,
		PostageContract: postageContract,
		BlockTime:       blockTime,
		QuoteTTL:        quoteTTL,
		GasMarginBPS:    gasMarginBPS,
	}
}

func (s *ChainQuoteSource) Quote(ctx context.Context, owner common.Address, inputs RegistryQuoteInputs) (LifecycleQuote, error) {
	if s == nil || s.Client == nil || s.QuoteTTL <= 0 || s.BlockTime <= 0 {
		return LifecycleQuote{}, ErrLifecycleNotConfigured
	}
	redundancy, ok := quoteRedundancyFor(inputs.Redundancy)
	if !ok {
		return LifecycleQuote{}, quote.ErrInvalidRedundancy
	}
	now := time.Now().UTC()
	economics, err := s.Client.Economics(ctx)
	if err != nil {
		return LifecycleQuote{}, err
	}
	gasPrice, err := s.Client.GasPrice(ctx)
	if err != nil {
		return LifecycleQuote{}, err
	}
	approveData, err := chainpkg.EncodeApprove(s.PostageContract, big.NewInt(1))
	if err != nil {
		return LifecycleQuote{}, err
	}
	approveEstimate, err := s.Client.EstimateGas(ctx, owner, s.BZZToken, approveData)
	if err != nil {
		return LifecycleQuote{}, err
	}
	approveGas, fits := gasLimitWithMargin(approveEstimate, s.GasMarginBPS)
	if !fits {
		return LifecycleQuote{}, quote.ErrOverflow
	}
	// Native gas is budgeted at the submitted fee cap: a node only accepts a
	// transaction when the sender holds gasLimit * maxFeePerGas.
	feeCap := new(big.Int).Mul(gasPrice, big.NewInt(2))
	priced, err := quote.Calculate(quote.Request{
		SizeBytes:    inputs.SizeBytes,
		Duration:     time.Duration(inputs.DurationDays) * 24 * time.Hour,
		Redundancy:   redundancy,
		BlockTime:    s.BlockTime,
		GasMarginBPS: s.GasMarginBPS,
	}, economics, quote.GasEstimates{
		ApproveGas: approveGas,
		CreateGas:  createBatchGasLimit,
		GasPrice:   feeCap,
	}, now, now, s.QuoteTTL)
	if err != nil {
		return LifecycleQuote{}, err
	}
	return LifecycleQuote{Quote: priced, GasFeeCap: feeCap, GasTipCap: new(big.Int).Set(gasPrice)}, nil
}

// Service.CreateRegistryWithQuote creates the registry identity, encrypted
// feed key, and owner membership only. No batch or publication work exists
// until the lifecycle worker observes sufficient funds and a confirmed chain
// purchase.
func (s *Service) CreateRegistryWithQuote(ctx context.Context, ownerUserID int64, slug, ensName string, anonymousPull bool, inputs RegistryQuoteInputs) (CreatedRegistry, error) {
	return s.createRegistryWithQuote(ctx, ownerUserID, slug, slug+"."+s.RegistryDomain, ensName, anonymousPull, inputs, nil)
}

func (s *Service) createRegistryWithQuote(ctx context.Context, ownerUserID int64, slug, host, ensName string, anonymousPull bool, inputs RegistryQuoteInputs, beforePersist func(*Registry) error) (CreatedRegistry, error) {
	if isNilDependency(s.Store) {
		return CreatedRegistry{}, errProvisioningNotConfigured
	}
	if s.FeedKeys == nil {
		return CreatedRegistry{}, errFeedKeyCipherNotConfigured
	}
	inputs, _, err := normalizeQuoteInputs(inputs)
	if err != nil {
		return CreatedRegistry{}, err
	}
	priv, err := generatePrivateKeyBytes()
	if err != nil {
		return CreatedRegistry{}, err
	}
	defer zeroBytes(priv)
	key, err := ethcrypto.ToECDSA(priv)
	if err != nil {
		return CreatedRegistry{}, err
	}
	registry := Registry{
		Slug:             slug,
		Host:             host,
		ENSName:          ensName,
		OwnerUserID:      ownerUserID,
		FeedOwnerAddress: strings.ToLower(ethcrypto.PubkeyToAddress(key.PublicKey).Hex()),
		AnonymousPull:    anonymousPull,
	}
	sizeBytes := int64(inputs.SizeBytes)
	durationDays := int64(inputs.DurationDays)
	redundancy := inputs.Redundancy
	registry.QuoteSizeBytes = &sizeBytes
	registry.QuoteDurationDays = &durationDays
	registry.QuoteRedundancy = &redundancy
	if beforePersist != nil {
		if err := beforePersist(&registry); err != nil {
			return CreatedRegistry{}, err
		}
	}
	created, err := s.Store.CreateLifecycleRegistry(ctx, registry, s.FeedKeys, priv, inputs)
	if err != nil {
		return CreatedRegistry{}, err
	}
	return CreatedRegistry{
		Registry: created,
		State:    LifecycleStateCreated,
		Bootstrap: BootstrapPublication{
			FeedOwnerAddress: created.FeedOwnerAddress,
			AuthPolicyFeed:   authPolicyFeedRef(created),
			StampPolicyFeed:  stampPolicyFeedRef(created),
		},
	}, nil
}

func normalizeQuoteInputs(inputs RegistryQuoteInputs) (RegistryQuoteInputs, quote.Redundancy, error) {
	red, ok := quoteRedundancyFor(inputs.Redundancy)
	if !ok || inputs.SizeBytes == 0 || inputs.DurationDays == 0 {
		return RegistryQuoteInputs{}, 0, ErrLifecyclePurchase
	}
	if inputs.DurationDays > uint64(math.MaxInt64/int64(24*time.Hour)) {
		return RegistryQuoteInputs{}, 0, ErrLifecyclePurchase
	}
	return inputs, red, nil
}
