package controlplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uncloud-registry/registry/internal/spec"
)

// Reconciler drives the transactional provisioning outbox: it claims durable
// bootstrap jobs, performs each logical publication stage (upload → feed update
// → verified read-back), persists progress between stages so retries resume
// without duplicating completed work, and transitions a registry to 'ready'
// only once all three canonical jobs complete verified read-back. Terminal policy failure is
// reached only through the explicit bounded-attempts rule.
//
// Claiming is concurrency-safe (guarded conditional UPDATE), bounded, and
// short-transaction — no SQL transaction is ever held during a network call.
// RunOnce is deterministic and self-contained for tests; Run wraps it in a
// bounded loop with context cancellation and graceful join.
type Reconciler struct {
	Store     *Store
	Documents ObjectStore
	Feeds     RegistryFeedUpdater
	// ResolveFeeds is the feed resolution/read contract: it independently
	// resolves a policy feed to the ref currently stored at it, so the
	// reconciler proves the feed the updater claims it wrote really points at
	// the uploaded object (a no-op/wrong/overwritten updater never completes).
	ResolveFeeds FeedResolver

	// Lease is how long one worker's claim holds a job before another worker
	// may reclaim it (stale-claim reclamation).
	Lease time.Duration
	// BatchSize bounds how many jobs a single claim pass processes.
	BatchSize int
	// MaxAttempts is the bounded rule for terminal failure: a job whose
	// attempts reach this value is marked failed and its registry 'failed'.
	MaxAttempts int
	// BackoffBase/BackoffMax bound the exponential retry schedule.
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// Interval is the idle delay between passes in the Run loop.
	Interval time.Duration

	// now is an injectable clock for determinism in tests. Zero means
	// time.Now().UTC().
	now func() time.Time

	// PolicyBeforeFence is a TEST-ONLY hook invoked after stage 1 and
	// immediately before the generation fence check, so a deterministic
	// cross-worker race can supersede a policy job's generation exactly at that
	// boundary. Production code never sets it.
	PolicyBeforeFence func(job PublicationJob)
	// PolicyAfterFeedWrite is a TEST-ONLY hook invoked immediately after the
	// external feed write and before the post-write supersede settle. Production
	// code never sets it.
	PolicyAfterFeedWrite func(job PublicationJob)
}

// Default reconciler tuning (bounded, worker-friendly, crash-safe).
const (
	defaultClaimLease   = 30 * time.Second
	defaultBatchSize    = 50
	defaultMaxAttempts  = 8
	defaultBackoffBase  = time.Second
	defaultBackoffMax   = 5 * time.Minute
	defaultLoopInterval = 2 * time.Second
)

// NewReconciler returns a Reconciler over an already-open store, a
// writable/readable object store, a feed updater, and a feed resolver. It
// FAILS CLOSED on any missing dependency (store, documents, feeds updater, or
// feed resolver) rather than constructing a reconciler that could silently
// skip a stage or complete an unverified job. It performs no I/O here; it is
// safe to construct after config and key material are validated.
func NewReconciler(store *Store, documents ObjectStore, feeds RegistryFeedUpdater, resolveFeeds FeedResolver) (*Reconciler, error) {
	// Every dependency is validated with isNilDependency, which also rejects a
	// nil-capable TYPED nil (e.g. a (*t)(nil) in an interface slot) that a
	// plain == nil test would miss and that would panic on first use.
	if isNilDependency(store) || isNilDependency(documents) || isNilDependency(feeds) {
		return nil, errReconcilerNotConfigured
	}
	if isNilDependency(resolveFeeds) {
		// Without feed resolution/read-back the reconciler cannot prove a
		// feed points at the uploaded object, so it must fail closed.
		return nil, errReconcilerNotConfigured
	}
	return &Reconciler{
		Store:        store,
		Documents:    documents,
		Feeds:        feeds,
		ResolveFeeds: resolveFeeds,
		Lease:        defaultClaimLease,
		BatchSize:    defaultBatchSize,
		MaxAttempts:  defaultMaxAttempts,
		BackoffBase:  defaultBackoffBase,
		BackoffMax:   defaultBackoffMax,
		Interval:     defaultLoopInterval,
	}, nil
}

// validate returns a data-free configuration error (never panics) when any
// dependency the reconciler needs to publish and verify a job is missing. It
// guards RunOnce even for an externally-constructed zero-value Reconciler.
func (r *Reconciler) validate() error {
	if r == nil {
		return errReconcilerNotConfigured
	}
	// isNilDependency also rejects a nil-capable typed nil in any dependency
	// slot, so a RunOnce on a facade that would panic on first use returns the
	// data-free configuration error instead.
	if isNilDependency(r.Store) || isNilDependency(r.Documents) || isNilDependency(r.Feeds) || isNilDependency(r.ResolveFeeds) {
		return errReconcilerNotConfigured
	}
	return nil
}

func (r *Reconciler) nowUTC() time.Time {
	if r.now != nil {
		return r.now().UTC()
	}
	return time.Now().UTC()
}

// RunOnce performs one deterministic reconciliation pass: claim a bounded
// batch of due/stale jobs and process each through its logical stages. It
// returns nil after a normal pass (retryable external failures are persisted
// as backoff, not returned); it returns an error only for fatal conditions
// (missing configuration, datastore, or lost-claim on persist). A missing
// dependency returns the data-free errReconcilerNotConfigured, never a panic.
// Test-injectable via reconciler.now and the store's clock where relevant.
func (r *Reconciler) RunOnce(ctx context.Context) error {
	if err := r.validate(); err != nil {
		return err
	}
	now := r.nowUTC()
	jobs, worker, err := r.Store.ClaimStalePublicationJobs(ctx, now, r.Lease, r.BatchSize)
	if err != nil {
		return fmt.Errorf("reconcile: claim: %w", err)
	}
	for i := range jobs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.reconcileJob(ctx, jobs[i], worker, now); err != nil {
			return err
		}
	}
	return nil
}

// Run is the bounded worker loop. It runs passes indefinitely until ctx is
// cancelled, idling Interval between passes and backing off on fatal errors. It
// returns when the context is done (nil, graceful), so an owner can start it in
// a goroutine and WaitGroup-join it after cancelling the context.
func (r *Reconciler) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil // graceful join on cancellation
		}
		if err := r.RunOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if err := waitFor(ctx, r.Interval); err != nil {
				return nil
			}
			continue
		}
		if err := waitFor(ctx, r.Interval); err != nil {
			return nil
		}
	}
}

// waitFor sleeps d respecting ctx cancellation; it returns ctx.Err() when the
// context is done first.
func waitFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// reconcileJob advances one claimed job through its persisted stages. Each
// network stage is followed by a persist of the resulting ref BEFORE the next
// stage, so a crash or failure between stages resumes without repeating a
// completed logical operation. All external workers fail retryably (persisted
// backoff); only datastore/persist failures are returned as fatal.
func (r *Reconciler) reconcileJob(ctx context.Context, job PublicationJob, worker string, now time.Time) error {
	reg, err := r.Store.FindRegistryByID(ctx, job.RegistryID)
	if err != nil {
		return fmt.Errorf("reconcile: load registry %d: %w", job.RegistryID, err)
	}
	if reg.ID != job.RegistryID {
		return fmt.Errorf("reconcile: loaded registry %d does not match job registry %d", reg.ID, job.RegistryID)
	}

	// Lifecycle revalidation: this job may have been claimed BEFORE its registry
	// failed (e.g. a sibling job hit the bounded terminal rule and atomically
	// failed the registry). A registry that is no longer eligible must never
	// bootstrap, publish, or complete on behalf of this job: perform no network
	// write and stop. Its job is terminally cancelled by the same atomic step
	// (FailPublicationJob), so it is never reclaimed either. A ready registry
	// remains eligible while it has an outstanding coalesced policy update.
	if !registryJobEligible(reg) {
		return nil
	}

	// A repo-index payload is independently validated before ANY external
	// write. The database enforces the same invariant, but a bypassed/corrupt
	// outbox row must never upload or publish an arbitrary index: the document
	// must decode under the strict spec contract, name this exact registry, and
	// contain no repositories (bootstrap publishes only the empty base index).
	if job.Kind == PublicationKindRepoIndex {
		if err := validateBootstrapRepoIndexPayload(reg, job.PayloadJSON); err != nil {
			return r.failRetryable(ctx, job, worker, now, "repo-index payload invalid")
		}
	}

	// Stages 1 and 2 are the control plane's OWN bootstrap publication. The
	// registry is still 'provisioning' by construction here (it is marked ready
	// only after all three jobs complete verified read-back, further below), so the
	// stamping key source would otherwise refuse it with the ready gate and
	// deadlock bootstrap: signing is refused until ready, and the registry
	// cannot become ready without signing. Grant exactly that narrow capability
	// on a child context around the two writing stages, BOUND to this job's
	// registry ID (so it can never sign for a different provisioning registry).
	// It is unexported-typed (bootstrap_stamp.go), so no externally-derived
	// request context can carry it; the key source additionally requires the
	// registry be ProvisioningStateProvisioning, so a failed registry is denied
	// even with the capability; stages 3-4 only read, so they keep the bare ctx.
	bootstrapCtx := withBootstrapStamp(ctx, reg.ID)

	// Stage 1 — upload the deterministic canonical payload. Skip when the
	// object ref is already persisted (upload completed on a prior attempt).
	if job.ObjectRef == "" {
		ref, err := putDocument(bootstrapCtx, r.Documents, reg, job.PayloadJSON)
		if err != nil {
			return r.failRetryable(ctx, job, worker, now, "upload failed")
		}
		if err := r.Store.SetPublicationObjectRef(ctx, job.ID, worker, ref); err != nil {
			if errors.Is(err, errLostClaim) {
				return r.settleSuperseded(ctx, job, now)
			}
			return fmt.Errorf("reconcile: persist object ref: %w", err)
		}
		job.ObjectRef = ref
	}

	// Revalidate between stages 1 and 2: the registry may have failed while
	// the upload/ref-persistence was in flight (a sibling's terminal failure
	// atomically fails the registry and cancels this job). A registry that has
	// left provisioning must not perform the feed-publication write either —
	// the guard is placed BEFORE stage 2, so a failure observed after the
	// upload/ref persistence still produces zero further network writes.
	still, err := r.stillEligible(ctx, job.RegistryID)
	if err != nil {
		return err
	}
	if !still {
		return nil
	}

	// Generation fence — the durable claim/generation check that MUST precede
	// the external feed write. A coalesced policy enqueue bumps the job's
	// generation and revokes its claim, so a worker holding an older generation
	// can never publish stale authorization after a replacement was enqueued:
	// it settles the job (re-enqueuing the CURRENT payload) and stops before any
	// feed write.
	if r.PolicyBeforeFence != nil {
		r.PolicyBeforeFence(job)
	}
	fenced, err := r.Store.PublicationJobFenced(ctx, job.ID, worker, job.Generation)
	if err != nil {
		return fmt.Errorf("reconcile: fence publication job: %w", err)
	}
	if !fenced {
		return r.settleSuperseded(ctx, job, now)
	}

	// Stage 2 — publish the feed pointing at the uploaded object. Skip when
	// the feed ref is already persisted. The registry's default stamp batch is
	// the exact postage batch that also stamped the uploaded object.
	if job.FeedRef == "" {
		feed, err := r.feedRefForJob(reg, job.Kind)
		if err != nil {
			return fmt.Errorf("reconcile: resolve feed for job kind: %w", err)
		}
		if err := r.Feeds.UpdateRegistryFeed(bootstrapCtx, reg, feed, job.ObjectRef, reg.DefaultStampBatchID, false); err != nil {
			return r.failRetryable(ctx, job, worker, now, "feed update failed")
		}
		if err := r.Store.SetPublicationFeedRef(ctx, job.ID, worker, feed); err != nil {
			if errors.Is(err, errLostClaim) {
				return r.settleSuperseded(ctx, job, now)
			}
			return fmt.Errorf("reconcile: persist feed ref: %w", err)
		}
		job.FeedRef = feed
	}

	// Post-write settle: if a coalesce superseded this generation during the
	// feed write, re-enqueue the CURRENT payload (repairing any stale write) and
	// stop; the outbox republishes the newest policy. A no-op when the
	// generation is unchanged.
	if r.PolicyAfterFeedWrite != nil {
		r.PolicyAfterFeedWrite(job)
	}
	if reset, err := r.Store.SettleSupersededPublicationJob(ctx, job.ID, job.Generation, now); err != nil {
		return fmt.Errorf("reconcile: settle superseded: %w", err)
	} else if reset {
		return nil
	}

	// Revalidate immediately before the verified read-back/completion path. The
	// registry may have failed while stages 1-2 were in flight (a sibling's
	// terminal failure atomically fails the registry and cancels this job). A
	// non-provisioning registry must not verify or complete a job.
	ok, err := r.stillEligible(ctx, job.RegistryID)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	// Stage 3 — verified feed resolution: the feed MUST independently resolve
	// to exactly the object ref the job uploaded. This is the explicit
	// feed read-back that closes the no-op/wrong/overwritten-updater gap:
	// persisting the feed_ref identifier is not proof. A feed that was never
	// published, points at a different ref, or was overwritten is retryable
	// (never a false completion). Both sides are canonicalized with the same
	// normalization the production resolver uses, so case differences on
	// genuine 64-hex refs are not a false mismatch while symbolic test refs
	// still compare exactly.
	feed, err := r.feedRefForJob(reg, job.Kind)
	if err != nil {
		return fmt.Errorf("reconcile: resolve feed for job kind: %w", err)
	}
	resolved, err := r.ResolveFeeds.ResolveFeed(ctx, feed)
	if err != nil || spec.CanonicalObjectRef(resolved) != spec.CanonicalObjectRef(job.ObjectRef) {
		return r.failRetryable(ctx, job, worker, now, "feed resolution mismatch")
	}

	// Stage 4 — verified object read-back: the uploaded object must return
	// exactly the expected policy bytes. A mismatch (or read failure) is
	// retryable, so a partially satisfying object store never falsely
	// completes a job.
	got, err := r.Documents.Get(ctx, job.ObjectRef)
	if err != nil || !bytes.Equal(got, job.PayloadJSON) {
		return r.failRetryable(ctx, job, worker, now, "read-back mismatch")
	}

	// Final revalidation immediately before completion: never complete a job
	// whose registry has since left provisioning.
	ok, err = r.stillEligible(ctx, job.RegistryID)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	// Completing a repo-index job confirms its head and marks the job
	// succeeded in ONE ownership-fenced transaction. A separate confirm would
	// let a reclaimed/cancelled worker overwrite durable head state before the
	// completion guard noticed it had lost the claim.
	var completeErr error
	if job.Kind == PublicationKindRepoIndex {
		completeErr = r.Store.CompleteRepoIndexPublicationJob(ctx, job.ID, worker, job.RegistryID, feed, job.ObjectRef, now)
	} else {
		completeErr = r.Store.CompletePublicationJob(ctx, job.ID, worker, now)
	}
	if completeErr != nil {
		if errors.Is(completeErr, errLostClaim) {
			// The claim was legitimately lost: the job was terminally cancelled
			// by its registry's failure, or reclaimed by a newer worker. Stop
			// without reporting completion; this is not a fatal condition.
			return nil
		}
		return fmt.Errorf("reconcile: complete job: %w", completeErr)
	}

	// A registry is 'ready' only when all three canonical bootstrap jobs are succeeded.
	done, err := r.Store.RegistryProvisioningJobsComplete(ctx, job.RegistryID)
	if err != nil {
		return fmt.Errorf("reconcile: check provisioning complete: %w", err)
	}
	if done {
		if err := r.Store.MarkRegistryReady(ctx, job.RegistryID); err != nil {
			return err
		}
	}
	// A ready registry's coalesced policy update clears policy_pending only
	// once BOTH policy jobs (auth and stamp) are verified succeeded. This is
	// the durable signal the API exposes as policyUpdatePending.
	verified, err := r.Store.RegistryPolicyJobsVerified(ctx, job.RegistryID)
	if err != nil {
		return fmt.Errorf("reconcile: check policy jobs verified: %w", err)
	}
	if verified {
		if err := r.Store.ClearRegistryPolicyPending(ctx, job.RegistryID); err != nil {
			return fmt.Errorf("reconcile: clear policy pending: %w", err)
		}
	}
	return nil
}

// registryJobEligible reports whether a publication job may still be advanced
// for a registry: it is either still provisioning (bootstrap) or a ready
// registry with an outstanding coalesced policy update.
func registryJobEligible(reg Registry) bool {
	if reg.ProvisioningState == ProvisioningStateProvisioning {
		return true
	}
	return reg.ProvisioningState == ProvisioningStateReady && reg.PolicyPending
}

// stillEligible reports whether the registry is still eligible for its claimed
// job, re-reading it fresh so a registry that failed mid-flight is observed.
func (r *Reconciler) stillEligible(ctx context.Context, registryID int64) (bool, error) {
	reg, err := r.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return false, fmt.Errorf("reconcile: reload registry %d: %w", registryID, err)
	}
	return registryJobEligible(reg), nil
}

// settleSuperseded re-enqueues the current payload of a job whose generation
// was superseded (or whose claim was lost) during an external write, so the
// newest policy is republished by a later pass. It never returns a fatal error
// for a legitimate lost claim.
func (r *Reconciler) settleSuperseded(ctx context.Context, job PublicationJob, now time.Time) error {
	if _, err := r.Store.SettleSupersededPublicationJob(ctx, job.ID, job.Generation, now); err != nil {
		return fmt.Errorf("reconcile: settle superseded: %w", err)
	}
	return nil
}

// failRetryable records a retryable failure with a sanitized LastError (a
// fixed coarse class, never payload/secret/internal response body) and applies
// the bounded backoff. When the bounded attempts rule is hit, FailPublicationJob
// atomically fails the registry AND terminally cancels its still-open sibling
// jobs in one transaction, so there is nothing left to do here. It returns nil
// so a retryable failure is not a fatal reconciler error.
func (r *Reconciler) failRetryable(ctx context.Context, job PublicationJob, worker string, now time.Time, class string) error {
	safe := sanitizeFailureClass(class)
	if _, err := r.Store.FailPublicationJob(ctx, job.ID, worker, now, r.MaxAttempts, r.BackoffBase, r.BackoffMax, safe); err != nil {
		return fmt.Errorf("reconcile: persist failure: %w", err)
	}
	return nil
}

// sanitizeFailureClass reduces a coarse class string to exactly what is safe to
// persist. It never propagates raw external error text.
func sanitizeFailureClass(class string) string {
	switch class {
	case "upload failed", "feed update failed", "feed resolution mismatch", "read-back mismatch", "repo-index payload invalid":
		return class
	default:
		return fmt.Sprintf("publication failed (%s)", truncate(class, 40))
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// validateBootstrapRepoIndexPayload applies the same strict decoder contract as
// the read path, plus the bootstrap-only constraints: the document names the
// exact registry being provisioned and its repository map is empty.
func validateBootstrapRepoIndexPayload(reg Registry, payload []byte) error {
	doc, err := spec.DecodeRepoIndexDocument(payload)
	if err != nil {
		return err
	}
	if doc.Registry != reg.Host {
		return errors.New("repo-index document registry mismatch")
	}
	if len(doc.Repos) != 0 {
		return errors.New("repo-index bootstrap document must have no repositories")
	}
	return nil
}

// feedRefForJob returns the exact deterministic feed reference for a canonical
// bootstrap job kind. Unknown kinds are an error rather than a silent stamp-feed
// fallback, so a corrupt outbox row can never publish to the wrong feed.
func (r *Reconciler) feedRefForJob(reg Registry, kind string) (string, error) {
	switch kind {
	case PublicationKindAuth:
		return authPolicyFeedRef(reg), nil
	case PublicationKindStamp:
		return stampPolicyFeedRef(reg), nil
	case PublicationKindRepoIndex:
		return spec.RepoIndexFeedRef(reg.FeedOwnerAddress), nil
	default:
		return "", fmt.Errorf("unknown publication job kind")
	}
}
