package controlplane

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

var (
	// ErrRepoNameClaimed means another live owner holds the durable name claim.
	ErrRepoNameClaimed = errors.New("repository name is durably claimed")
	// ErrRepoNameClaimLost means completion/release was attempted by a stale or
	// mismatched owner, or after the lease expired.
	ErrRepoNameClaimLost = errors.New("repository name claim is not owned by this writer")
)

const (
	RepoNameClaimKindPush   = "push"
	RepoNameClaimKindCreate = "create"
	// DefaultRepoNameClaimLease bounds crash recovery. Chain work must finish
	// inside this lease; no SQLite transaction or process lock is held during it.
	DefaultRepoNameClaimLease = 30 * time.Minute
	maxRepoNameClaimLease     = 24 * time.Hour
)

// RepoNameClaim is the exact durable owner of one repository name.
type RepoNameClaim struct {
	RegistryID     int64
	Name           string
	OwnerKind      string
	OwnerID        int64
	Token          string
	LeaseExpiresAt time.Time
}

func validateRepoNameClaim(registryID int64, name, kind string, ownerID int64, lease time.Duration) error {
	if registryID <= 0 || name == "" || len(name) > 100 || lease <= 0 || lease > maxRepoNameClaimLease {
		return ErrStorageInvalid
	}
	switch kind {
	case RepoNameClaimKindPush:
		if ownerID != 0 {
			return ErrStorageInvalid
		}
	case RepoNameClaimKindCreate:
		if ownerID <= 0 {
			return ErrStorageInvalid
		}
	default:
		return ErrStorageInvalid
	}
	return nil
}

// AcquireRepoNameClaim atomically claims a name. A live claim held by a
// different owner returns ErrRepoNameClaimed. An explicit creator may recover
// its own unexpired claim by exact owner kind/id; an expired claim is stolen by
// the next writer, so crashes are bounded by the lease.
func (s *Store) AcquireRepoNameClaim(ctx context.Context, registryID int64, name, kind string, ownerID int64, now time.Time, lease time.Duration) (RepoNameClaim, error) {
	if s == nil || s.DB == nil {
		return RepoNameClaim{}, ErrStorageUnavailable
	}
	if err := validateRepoNameClaim(registryID, name, kind, ownerID, lease); err != nil {
		return RepoNameClaim{}, err
	}
	var claim RepoNameClaim
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		got, err := acquireRepoNameClaimTx(ctx, c, registryID, name, kind, ownerID, now, lease)
		if err != nil {
			return err
		}
		claim = got
		return nil
	})
	if err != nil {
		return RepoNameClaim{}, err
	}
	return claim, nil
}

func acquireRepoNameClaimTx(ctx context.Context, c *sql.Conn, registryID int64, name, kind string, ownerID int64, now time.Time, lease time.Duration) (RepoNameClaim, error) {
	now = now.UTC()
	leaseUntil := now.Add(lease)
	var currentKind, token, expiresText string
	var currentOwner int64
	err := c.QueryRowContext(ctx, `select owner_kind, owner_id, owner_token, lease_expires_at
		from repo_name_claims where registry_id = ? and name = ?`, registryID, name).
		Scan(&currentKind, &currentOwner, &token, &expiresText)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return RepoNameClaim{}, ErrStorageUnavailable
	}
	if err == nil {
		expires, perr := time.Parse(time.RFC3339Nano, expiresText)
		if perr != nil {
			return RepoNameClaim{}, ErrStorageUnavailable
		}
		owned := currentKind == kind && currentOwner == ownerID
		if expires.After(now) && !(kind == RepoNameClaimKindCreate && owned) {
			return RepoNameClaim{}, ErrRepoNameClaimed
		}
		if owned && kind == RepoNameClaimKindCreate {
			if _, err := c.ExecContext(ctx, `update repo_name_claims set lease_expires_at = ?, updated_at = ?
				where registry_id = ? and name = ? and owner_kind = ? and owner_id = ? and owner_token = ?`,
				leaseUntil.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), registryID, name, currentKind, currentOwner, token); err != nil {
				return RepoNameClaim{}, ErrStorageUnavailable
			}
			return RepoNameClaim{RegistryID: registryID, Name: name, OwnerKind: currentKind, OwnerID: currentOwner, Token: token, LeaseExpiresAt: leaseUntil}, nil
		}
	} else {
		token, err = newRepoNameClaimToken()
		if err != nil {
			return RepoNameClaim{}, ErrStorageUnavailable
		}
		_, err = c.ExecContext(ctx, `insert into repo_name_claims
			(registry_id, name, owner_kind, owner_id, owner_token, lease_expires_at, created_at, updated_at)
			values (?, ?, ?, ?, ?, ?, ?, ?)`, registryID, name, kind, ownerID, token,
			leaseUntil.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
		if err != nil {
			return RepoNameClaim{}, ErrStorageUnavailable
		}
		return RepoNameClaim{RegistryID: registryID, Name: name, OwnerKind: kind, OwnerID: ownerID, Token: token, LeaseExpiresAt: leaseUntil}, nil
	}
	token, err = newRepoNameClaimToken()
	if err != nil {
		return RepoNameClaim{}, ErrStorageUnavailable
	}
	res, err := c.ExecContext(ctx, `update repo_name_claims
		set owner_kind = ?, owner_id = ?, owner_token = ?, lease_expires_at = ?, updated_at = ?
		where registry_id = ? and name = ? and lease_expires_at <= ?`,
		kind, ownerID, token, leaseUntil.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
		registryID, name, now.Format(time.RFC3339Nano))
	if err != nil {
		return RepoNameClaim{}, ErrStorageUnavailable
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return RepoNameClaim{}, ErrRepoNameClaimed
	}
	return RepoNameClaim{RegistryID: registryID, Name: name, OwnerKind: kind, OwnerID: ownerID, Token: token, LeaseExpiresAt: leaseUntil}, nil
}

// ValidateRepoNameClaim proves the caller still owns a live exact claim.
func (s *Store) ValidateRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error {
	if s == nil || s.DB == nil || claim.RegistryID <= 0 || claim.Name == "" || claim.Token == "" {
		return ErrRepoNameClaimLost
	}
	var token, expiresText string
	err := s.DB.QueryRowContext(ctx, `select owner_token, lease_expires_at from repo_name_claims
		where registry_id = ? and name = ? and owner_kind = ? and owner_id = ?`,
		claim.RegistryID, claim.Name, claim.OwnerKind, claim.OwnerID).Scan(&token, &expiresText)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRepoNameClaimLost
	}
	if err != nil {
		return ErrStorageUnavailable
	}
	expires, err := time.Parse(time.RFC3339Nano, expiresText)
	if err != nil || !expires.After(now.UTC()) || token != claim.Token {
		return ErrRepoNameClaimLost
	}
	return nil
}

// RenewRepoNameClaim extends a live claim only for its exact token. It lets a
// slow external operation retain ownership without holding a database lock.
func (s *Store) RenewRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time, lease time.Duration) error {
	if s == nil || s.DB == nil || claim.RegistryID <= 0 || claim.Name == "" || claim.Token == "" ||
		lease <= 0 || lease > maxRepoNameClaimLease {
		return ErrRepoNameClaimLost
	}
	now = now.UTC()
	res, err := s.DB.ExecContext(ctx, `update repo_name_claims
		set lease_expires_at = ?, updated_at = ?
		where registry_id = ? and name = ? and owner_kind = ? and owner_id = ? and owner_token = ?
		  and lease_expires_at > ?`,
		now.Add(lease).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), claim.RegistryID, claim.Name,
		claim.OwnerKind, claim.OwnerID, claim.Token, now.Format(time.RFC3339Nano))
	if err != nil {
		return ErrStorageUnavailable
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrRepoNameClaimLost
	}
	return nil
}

// ReleaseRepoNameClaim deletes a claim only for the exact live owner. It is
// safe to retry after a crash; a mismatched/stale owner is rejected.
func (s *Store) ReleaseRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error {
	return s.finishRepoNameClaim(ctx, claim, now)
}

// CompleteRepoNameClaim is the success-path release. It uses the same exact
// owner check as ReleaseRepoNameClaim.
func (s *Store) CompleteRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error {
	return s.finishRepoNameClaim(ctx, claim, now)
}

func (s *Store) finishRepoNameClaim(ctx context.Context, claim RepoNameClaim, now time.Time) error {
	if s == nil || s.DB == nil || claim.RegistryID <= 0 || claim.Name == "" || claim.Token == "" {
		return ErrRepoNameClaimLost
	}
	res, err := s.DB.ExecContext(ctx, `delete from repo_name_claims
		where registry_id = ? and name = ? and owner_kind = ? and owner_id = ? and owner_token = ?
		  and lease_expires_at > ?`, claim.RegistryID, claim.Name, claim.OwnerKind, claim.OwnerID,
		claim.Token, now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return ErrStorageUnavailable
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrRepoNameClaimLost
	}
	return nil
}

func newRepoNameClaimToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}
