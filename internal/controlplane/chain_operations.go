package controlplane

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"
)

// Chain operation vocabulary. These literals are the exact migration-22
// vocabulary; they are never widened in Go without a schema migration.
const (
	ChainOperationKindBuy   = "buy"
	ChainOperationKindTopUp = "topup"

	ChainOperationStepApprove = "approve"
	ChainOperationStepCreate  = "create"
	ChainOperationStepTopUp   = "topup"

	ChainOperationStatusReserved  = "reserved"
	ChainOperationStatusSigned    = "signed"
	ChainOperationStatusBroadcast = "broadcast"
	ChainOperationStatusConfirmed = "confirmed"
	ChainOperationStatusFailed    = "failed"
)

// Chain-operation errors are fixed and data-free. They classify the durable
// state machine for callers (and are safe to log) without carrying transaction
// bytes, hashes, amounts, RPC payloads, or key material.
var (
	ErrChainOperationInvalid                 = errors.New("controlplane: invalid chain operation")
	ErrChainOperationActive                  = errors.New("controlplane: another chain operation is active")
	ErrChainOperationNotFound                = errors.New("controlplane: chain operation not found")
	ErrChainOperationTransition              = errors.New("controlplane: illegal chain operation transition")
	ErrChainOperationTerminal                = errors.New("controlplane: chain operation is terminal")
	ErrChainOperationReceiptConflict         = errors.New("controlplane: chain operation receipt conflicts with the recorded receipt")
	ErrChainOperationReplacementUnauthorized = errors.New("controlplane: chain operation replacement is not authorized")
)

const maxChainOperationReasonBytes = 512
const maxChainTransactionBytes = 1 << 20

// validateChainOperationKindStep enforces the migration-22 kind/step agreement
// before the insert so callers receive a stable classification rather than a
// raw CHECK-constraint failure.
func validateChainOperationKindStep(kind, step string) error {
	switch {
	case kind == ChainOperationKindBuy && (step == ChainOperationStepApprove || step == ChainOperationStepCreate):
		return nil
	case kind == ChainOperationKindTopUp && (step == ChainOperationStepApprove || step == ChainOperationStepTopUp):
		return nil
	default:
		return ErrChainOperationInvalid
	}
}

func getChainOperation(ctx context.Context, q execQuerier, id int64, op *ChainOperation) error {
	row := q.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations where id = ?`, id)
	if err := scanChainOperation(row, op); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrChainOperationNotFound
		}
		return err
	}
	return nil
}

// ReserveChainOperation durably starts one transaction step for a registry.
// The migration-22 partial unique index permits at most one reserved/signed/
// broadcast row per registry, so two concurrent buys or top-ups cannot both
// begin. A reserved row intentionally carries no nonce, raw transaction, or
// hash: signing happens only after this commit (the reserved-before-signing
// crash window).
func (s *Store) ReserveChainOperation(ctx context.Context, registryID int64, kind, step string) (ChainOperation, error) {
	if registryID <= 0 {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	if err := validateChainOperationKindStep(kind, step); err != nil {
		return ChainOperation{}, err
	}
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		row, err := reserveChainOperationTx(ctx, c, registryID, kind, step, "", 0, s.nowUTC())
		if err != nil {
			return err
		}
		op = row
		return nil
	})
	if err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

// reserveChainOperationTx inserts one reserved step. A non-empty intentKind and
// positive intentID bind the row to the exact logical storage intent; migration
// triggers refuse a mismatched registry/kind/step/stage.
func reserveChainOperationTx(ctx context.Context, c *sql.Conn, registryID int64, kind, step, intentKind string, intentID int64, now time.Time) (ChainOperation, error) {
	if err := validateChainOperationKindStep(kind, step); err != nil {
		return ChainOperation{}, err
	}
	var lifecycleState string
	var replacementAuthorized int
	if err := c.QueryRowContext(ctx, `select provisioning_state, replacement_authorized from registries where id = ?`, registryID).
		Scan(&lifecycleState, &replacementAuthorized); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChainOperation{}, ErrChainOperationInvalid
		}
		return ChainOperation{}, err
	}
	consumeReplacement := false
	if lifecycleState == LifecycleStateBuying && kind == ChainOperationKindBuy &&
		(step == ChainOperationStepApprove || step == ChainOperationStepCreate) {
		var failed int
		if err := c.QueryRowContext(ctx, `select count(*) from chain_operations
			where registry_id = ? and kind = ? and step = ? and status = ?`,
			registryID, kind, step, ChainOperationStatusFailed).Scan(&failed); err != nil {
			return ChainOperation{}, err
		}
		if failed > 0 {
			if replacementAuthorized != 1 {
				return ChainOperation{}, ErrChainOperationReplacementUnauthorized
			}
			consumeReplacement = true
		}
	}
	var intent any
	if intentKind != "" {
		if (intentKind != "topup" && intentKind != "repository") || intentID <= 0 {
			return ChainOperation{}, ErrChainOperationInvalid
		}
		intent = intentKind
	}
	var idValue any
	if intentID > 0 {
		idValue = intentID
	}
	nowText := now.UTC().Format(time.RFC3339)
	res, err := c.ExecContext(ctx, `insert into chain_operations
		(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
		values (?, ?, ?, ?, 0, 0, ?, ?, ?, ?)`,
		registryID, kind, step, ChainOperationStatusReserved, intent, idValue, nowText, nowText)
	if err != nil {
		if isUniqueConstraintViolation(err) {
			return ChainOperation{}, ErrChainOperationActive
		}
		return ChainOperation{}, err
	}
	if consumeReplacement {
		res, err := c.ExecContext(ctx, `update registries set replacement_authorized = 0
			where id = ? and provisioning_state = ? and replacement_authorized = 1`,
			registryID, LifecycleStateBuying)
		if err != nil {
			return ChainOperation{}, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return ChainOperation{}, err
		}
		if n != 1 {
			return ChainOperation{}, ErrChainOperationReplacementUnauthorized
		}
	}
	id, err := res.LastInsertId()
	if err != nil {
		return ChainOperation{}, err
	}
	var op ChainOperation
	if err := getChainOperation(ctx, c, id, &op); err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

// ActiveChainOperation returns the registry's single in-flight operation, if
// any. Terminal rows are deliberately excluded so a completed step does not
// block the next step in the same logical buy/top-up.
func (s *Store) ActiveChainOperation(ctx context.Context, registryID int64) (ChainOperation, bool, error) {
	row := s.DB.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations
		where registry_id = ? and status in (?, ?, ?)
		order by id desc limit 1`,
		registryID, ChainOperationStatusReserved, ChainOperationStatusSigned, ChainOperationStatusBroadcast)
	var op ChainOperation
	if err := scanChainOperation(row, &op); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChainOperation{}, false, nil
		}
		return ChainOperation{}, false, err
	}
	return op, true, nil
}

// LatestChainOperation returns the most recently created operation for a
// registry, including terminal rows. The executor uses it to recognize a
// completion replay of the immediately preceding step.
func (s *Store) LatestChainOperation(ctx context.Context, registryID int64) (ChainOperation, bool, error) {
	if registryID <= 0 {
		return ChainOperation{}, false, ErrChainOperationInvalid
	}
	row := s.DB.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations
		where registry_id = ? order by id desc limit 1`, registryID)
	var op ChainOperation
	if err := scanChainOperation(row, &op); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChainOperation{}, false, nil
		}
		return ChainOperation{}, false, err
	}
	return op, true, nil
}

// LatestChainOperationForStep returns the most recent durable attempt for one
// logical step. Lifecycle retries use this to retain a confirmed approval
// while replacing only a reverted create attempt.
func (s *Store) LatestChainOperationForStep(ctx context.Context, registryID int64, kind, step string) (ChainOperation, bool, error) {
	if registryID <= 0 {
		return ChainOperation{}, false, ErrChainOperationInvalid
	}
	if err := validateChainOperationKindStep(kind, step); err != nil {
		return ChainOperation{}, false, err
	}
	row := s.DB.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations
		where registry_id = ? and kind = ? and step = ? order by id desc limit 1`, registryID, kind, step)
	var op ChainOperation
	if err := scanChainOperation(row, &op); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChainOperation{}, false, nil
		}
		return ChainOperation{}, false, err
	}
	return op, true, nil
}

// GetChainOperation reads one row by id.
func (s *Store) GetChainOperation(ctx context.Context, id int64) (ChainOperation, error) {
	if id <= 0 {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	var op ChainOperation
	if err := getChainOperation(ctx, s.DB, id, &op); err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

// ListChainOperationsForRegistry returns the registry's operation history in
// ascending id order. It is used by lifecycle code and tests; it is not a
// public API surface.
func (s *Store) ListChainOperationsForRegistry(ctx context.Context, registryID int64) ([]ChainOperation, error) {
	if registryID <= 0 {
		return nil, ErrChainOperationInvalid
	}
	rows, err := s.DB.QueryContext(ctx, `select `+chainOperationColumns+` from chain_operations
		where registry_id = ? order by id asc`, registryID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ChainOperation
	for rows.Next() {
		var op ChainOperation
		if err := scanChainOperation(rows, &op); err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	return out, rows.Err()
}

// ChainOperationSigner constructs and signs a transaction for the allocated
// nonce. It runs while the store holds the single-writer transaction, so nonce
// allocation and the immutable signed-material write are atomic.
type ChainOperationSigner func(nonce uint64) (raw []byte, hash string, err error)

// SignReservedChainOperation allocates the next nonce for the registry and
// persists the raw transaction, hash, and nonce atomically. The reserved row
// is visible before signing (crash window), and once signed its nonce/raw/hash
// are immutable: a second signing attempt is refused without invoking the
// signer. A signer error rolls back to the unchanged reserved row.
func (s *Store) SignReservedChainOperation(ctx context.Context, id int64, sign ChainOperationSigner) (ChainOperation, error) {
	if id <= 0 || sign == nil {
		return ChainOperation{}, ErrChainOperationInvalid
	}

	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := getChainOperation(ctx, c, id, &op); err != nil {
			return err
		}
		switch op.Status {
		case ChainOperationStatusReserved:
			// Legal signing state.
		case ChainOperationStatusSigned, ChainOperationStatusBroadcast:
			return ErrChainOperationTransition
		case ChainOperationStatusConfirmed, ChainOperationStatusFailed:
			return ErrChainOperationTerminal
		default:
			return ErrChainOperationTransition
		}
		if op.Nonce != nil || op.RawTransaction != nil || op.TransactionHash != nil {
			return ErrChainOperationTransition
		}

		var maxNonce sql.NullInt64
		if err := c.QueryRowContext(ctx, `select max(nonce) from chain_operations
			where registry_id = ? and nonce is not null`, op.RegistryID).Scan(&maxNonce); err != nil {
			return err
		}
		var nonce uint64
		if maxNonce.Valid {
			if maxNonce.Int64 < 0 || maxNonce.Int64 == math.MaxInt64 {
				return ErrChainOperationInvalid
			}
			nonce = uint64(maxNonce.Int64) + 1
		}

		raw, hash, err := sign(nonce)
		if err != nil {
			return err
		}
		if len(raw) == 0 || len(raw) > maxChainTransactionBytes {
			return ErrChainOperationInvalid
		}
		if !validChainTransactionHash(hash) {
			return ErrChainOperationInvalid
		}

		now := s.nowUTC().Format(time.RFC3339)
		res, err := c.ExecContext(ctx, `update chain_operations
			set status = ?, nonce = ?, raw_transaction = ?, transaction_hash = ?, updated_at = ?
			where id = ? and status = ? and nonce is null and raw_transaction is null and transaction_hash is null`,
			ChainOperationStatusSigned, int64(nonce), raw, hash, now, id, ChainOperationStatusReserved)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrChainOperationTransition
		}
		return getChainOperation(ctx, c, id, &op)
	})
	if err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

func validChainTransactionHash(hash string) bool {
	if len(hash) != 66 || hash[0] != '0' || hash[1] != 'x' {
		return false
	}
	for i := 2; i < len(hash); i++ {
		ch := hash[i]
		if (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F') {
			continue
		}
		return false
	}
	return true
}

// MarkChainOperationBroadcast records that the signed bytes were accepted by
// the network boundary. It is idempotent while already broadcast; terminal
// rows and unsigned rows are refused.
func (s *Store) MarkChainOperationBroadcast(ctx context.Context, id int64) (ChainOperation, error) {
	if id <= 0 {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := getChainOperation(ctx, c, id, &op); err != nil {
			return err
		}
		switch op.Status {
		case ChainOperationStatusBroadcast:
			return nil
		case ChainOperationStatusSigned:
			// Legal transition.
		case ChainOperationStatusConfirmed, ChainOperationStatusFailed:
			return ErrChainOperationTerminal
		default:
			return ErrChainOperationTransition
		}
		now := s.nowUTC().Format(time.RFC3339)
		res, err := c.ExecContext(ctx, `update chain_operations
			set status = ?, attempts = attempts + 1, updated_at = ?
			where id = ? and status = ?`,
			ChainOperationStatusBroadcast, now, id, ChainOperationStatusSigned)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrChainOperationTransition
		}
		return getChainOperation(ctx, c, id, &op)
	})
	if err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

// CompleteChainOperation atomically moves a broadcast operation to its terminal
// confirmed/failed state with the coherent receipt projection. An identical
// replay is idempotent; a different receipt for the same operation is refused.
// Failed rows always carry a bounded, data-free reason and are never
// retryable (a reverted transaction is terminal).
func (s *Store) CompleteChainOperation(ctx context.Context, id int64, receiptStatus int, blockNumber int64, receiptData []byte, failureReason string) (ChainOperation, error) {
	if id <= 0 || blockNumber < 0 || (receiptStatus != 0 && receiptStatus != 1) {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	if receiptStatus == 0 {
		if failureReason == "" || len(failureReason) > maxChainOperationReasonBytes {
			return ChainOperation{}, ErrChainOperationInvalid
		}
	} else if failureReason != "" {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	if receiptData == nil {
		receiptData = []byte{}
	}

	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := getChainOperation(ctx, c, id, &op); err != nil {
			return err
		}
		switch op.Status {
		case ChainOperationStatusConfirmed:
			if receiptStatus == 1 && op.ReceiptStatus != nil && *op.ReceiptStatus == 1 &&
				op.ReceiptBlockNumber != nil && *op.ReceiptBlockNumber == blockNumber &&
				bytes.Equal(op.ReceiptData, receiptData) && op.FailureReason == nil {
				return nil
			}
			return ErrChainOperationReceiptConflict
		case ChainOperationStatusFailed:
			if receiptStatus == 0 && op.ReceiptStatus != nil && *op.ReceiptStatus == 0 &&
				op.ReceiptBlockNumber != nil && *op.ReceiptBlockNumber == blockNumber &&
				bytes.Equal(op.ReceiptData, receiptData) &&
				op.FailureReason != nil && *op.FailureReason == failureReason {
				return nil
			}
			return ErrChainOperationReceiptConflict
		case ChainOperationStatusBroadcast:
			// Legal transition.
		default:
			return ErrChainOperationTransition
		}

		status := ChainOperationStatusConfirmed
		var reason any
		if receiptStatus == 0 {
			status = ChainOperationStatusFailed
			reason = failureReason
		}
		now := s.nowUTC().Format(time.RFC3339)
		res, err := c.ExecContext(ctx, `update chain_operations
			set status = ?, receipt_status = ?, receipt_block_number = ?, receipt_data = ?,
				failure_reason = ?, retryable = 0, updated_at = ?
			where id = ? and status = ?`,
			status, receiptStatus, blockNumber, receiptData, reason, now, id, ChainOperationStatusBroadcast)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrChainOperationTransition
		}
		return getChainOperation(ctx, c, id, &op)
	})
	if err != nil {
		return ChainOperation{}, err
	}
	return op, nil
}

// String renders only non-sensitive operation metadata. It never includes raw
// transaction or receipt bytes.
func (op ChainOperation) String() string {
	return fmt.Sprintf("chain operation %d registry=%d kind=%s step=%s status=%s", op.ID, op.RegistryID, op.Kind, op.Step, op.Status)
}
