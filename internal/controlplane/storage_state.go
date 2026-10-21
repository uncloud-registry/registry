package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"time"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
)

const (
	storageTopUpStageQuoted          = "quoted"
	storageTopUpStageApproveReserved = "approve_reserved"
	storageTopUpStageApproved        = "approved"
	storageTopUpStageTopUpReserved   = "topup_reserved"
	storageTopUpStageConfirmed       = "confirmed"
	storageTopUpStageCompleted       = "completed"
	storageTopUpStageFailed          = "failed"

	repositoryCreateStageReserved        = "reserved"
	repositoryCreateStageApproveReserved = "approve_reserved"
	repositoryCreateStageApproved        = "approved"
	repositoryCreateStageCreateReserved  = "create_reserved"
	repositoryCreateStageCreated         = "created"
	repositoryCreateStagePersisted       = "batch_persisted"
	repositoryCreateStagePending         = "pending_index"
	repositoryCreateStageCompleted       = "completed"
	repositoryCreateStageFailed          = "failed"
	repositoryCreateStageConflict        = "conflict"
)

// StorageTopUp is one durable logical top-up. Pricing is the authoritative
// request persisted at acceptance; retries must use it verbatim.
type StorageTopUp struct {
	ID                 int64
	RegistryID         int64
	BatchID            [32]byte
	Days               int
	Stage              string
	ApproveOperationID *int64
	TopUpOperationID   *int64
	Pricing            TopUpPricing
	QuoteExpiresAt     time.Time
	ResultingExpiryAt  *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// RepositoryCreate is one durable repository-creation intent. Management rows
// carry the default batch and no purchase quote. Dedicated rows carry the exact
// quote/nonce plus, once confirmed, the purchased batch.
type RepositoryCreate struct {
	ID                     int64
	RegistryID             int64
	Name                   string
	Mode                   string
	SizeBytes              int64
	DurationDays           int
	Redundancy             string
	Stage                  string
	BatchID                *[32]byte
	BatchNonce             *[32]byte
	ApproveOperationID     *int64
	CreateOperationID      *int64
	Depth                  uint8
	InitialBalancePerChunk *big.Int
	TotalBZZ               *big.Int
	NativeGasCost          *big.Int
	ApproveGas             uint64
	CreateGas              uint64
	GasFeeCap              *big.Int
	GasTipCap              *big.Int
	QuoteExpiresAt         *time.Time
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

const storageTopUpColumns = `id, registry_id, batch_id, days, stage, approve_operation_id,
	topup_operation_id, amount_per_chunk, total_bzz, native_gas_cost, last_price,
	approve_gas, topup_gas, gas_fee_cap, gas_tip_cap, quote_expires_at,
	resulting_expiry_at, created_at, updated_at`

const repositoryCreateColumns = `id, registry_id, name, mode, size_bytes, duration_days,
	redundancy, stage, batch_id, batch_nonce, approve_operation_id, create_operation_id,
	depth, initial_balance_per_chunk, total_bzz, native_gas_cost, approve_gas, create_gas,
	gas_fee_cap, gas_tip_cap, quote_expires_at, created_at, updated_at`

func scanStorageTopUp(row scanRow, out *StorageTopUp) error {
	var rawBatch []byte
	var approveID, topupID sql.NullInt64
	var amountText, totalText, gasText, priceText, feeCapText, tipCapText string
	var approveGas, topupGas int64
	var quoteExpiresText string
	var resultingText sql.NullString
	var createdText, updatedText string
	if err := row.Scan(&out.ID, &out.RegistryID, &rawBatch, &out.Days, &out.Stage,
		&approveID, &topupID, &amountText, &totalText, &gasText, &priceText,
		&approveGas, &topupGas, &feeCapText, &tipCapText, &quoteExpiresText,
		&resultingText, &createdText, &updatedText); err != nil {
		return err
	}
	if len(rawBatch) != 32 {
		return ErrStorageUnavailable
	}
	copy(out.BatchID[:], rawBatch)
	if approveID.Valid {
		v := approveID.Int64
		out.ApproveOperationID = &v
	}
	if topupID.Valid {
		v := topupID.Int64
		out.TopUpOperationID = &v
	}
	parse := func(text string, positive bool) (*big.Int, error) {
		v, ok := new(big.Int).SetString(text, 10)
		if !ok || v.Sign() < 0 || (positive && v.Sign() == 0) {
			return nil, ErrStorageUnavailable
		}
		return v, nil
	}
	var err error
	if out.Pricing.AmountPerChunk, err = parse(amountText, true); err != nil {
		return err
	}
	if out.Pricing.TotalBZZ, err = parse(totalText, true); err != nil {
		return err
	}
	if out.Pricing.NativeGasCost, err = parse(gasText, false); err != nil {
		return err
	}
	if out.Pricing.LastPrice, err = parse(priceText, true); err != nil {
		return err
	}
	if out.Pricing.GasFeeCap, err = parse(feeCapText, true); err != nil {
		return err
	}
	if out.Pricing.GasTipCap, err = parse(tipCapText, true); err != nil {
		return err
	}
	if approveGas <= 0 || topupGas <= 0 {
		return ErrStorageUnavailable
	}
	out.Pricing.ApproveGas = uint64(approveGas)
	out.Pricing.TopUpGas = uint64(topupGas)
	if out.QuoteExpiresAt, err = time.Parse(time.RFC3339Nano, quoteExpiresText); err != nil {
		return ErrStorageUnavailable
	}
	if resultingText.Valid {
		v, err := time.Parse(time.RFC3339Nano, resultingText.String)
		if err != nil {
			return ErrStorageUnavailable
		}
		out.ResultingExpiryAt = &v
	}
	if out.CreatedAt, err = time.Parse(time.RFC3339Nano, createdText); err != nil {
		return ErrStorageUnavailable
	}
	if out.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedText); err != nil {
		return ErrStorageUnavailable
	}
	out.Pricing.ValidUntil = out.QuoteExpiresAt
	return nil
}

// FindActiveStorageTopUp returns the non-terminal logical top-up for a request
// key. A completed/failed operation never blocks a later deliberate top-up.
func (s *Store) FindActiveStorageTopUp(ctx context.Context, registryID int64, batchID [32]byte, days int) (StorageTopUp, bool, error) {
	if s == nil || s.DB == nil || registryID <= 0 || days < 1 {
		return StorageTopUp{}, false, ErrStorageNotFound
	}
	row := s.DB.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups
		where registry_id = ? and batch_id = ? and days = ? and stage not in (?, ?)
		order by id desc limit 1`, registryID, batchID[:], days, storageTopUpStageCompleted, storageTopUpStageFailed)
	var out StorageTopUp
	if err := scanStorageTopUp(row, &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StorageTopUp{}, false, nil
		}
		return StorageTopUp{}, false, ErrStorageUnavailable
	}
	return out, true, nil
}

// CreateOrResumeStorageTopUp atomically claims the request key. The first
// caller's persisted quote wins; a concurrent caller resumes that exact row.
func (s *Store) CreateOrResumeStorageTopUp(ctx context.Context, intent StorageTopUp, now time.Time) (StorageTopUp, error) {
	var out StorageTopUp
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		row := c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups
			where registry_id = ? and batch_id = ? and days = ? and stage not in (?, ?)
			order by id desc limit 1`, intent.RegistryID, intent.BatchID[:], intent.Days, storageTopUpStageCompleted, storageTopUpStageFailed)
		if err := scanStorageTopUp(row, &out); err == nil {
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return ErrStorageUnavailable
		}
		nowText := now.UTC().Format(time.RFC3339Nano)
		res, err := c.ExecContext(ctx, `insert into storage_topups
			(registry_id, batch_id, days, stage, amount_per_chunk, total_bzz,
			 native_gas_cost, last_price, approve_gas, topup_gas, gas_fee_cap,
			 gas_tip_cap, quote_expires_at, created_at, updated_at)
			values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			intent.RegistryID, intent.BatchID[:], intent.Days, storageTopUpStageQuoted,
			intent.Pricing.AmountPerChunk.String(), intent.Pricing.TotalBZZ.String(),
			intent.Pricing.NativeGasCost.String(), intent.Pricing.LastPrice.String(),
			intent.Pricing.ApproveGas, intent.Pricing.TopUpGas, intent.Pricing.GasFeeCap.String(),
			intent.Pricing.GasTipCap.String(), intent.Pricing.ValidUntil.UTC().Format(time.RFC3339Nano), nowText, nowText)
		if err != nil {
			// A concurrent claim may have won the partial unique index. Resume it
			// rather than surfacing a spurious conflict.
			row := c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups
				where registry_id = ? and batch_id = ? and days = ? and stage not in (?, ?)
				order by id desc limit 1`, intent.RegistryID, intent.BatchID[:], intent.Days, storageTopUpStageCompleted, storageTopUpStageFailed)
			if scanStorageTopUp(row, &out) == nil {
				return nil
			}
			return ErrStorageConflict
		}
		id, err := res.LastInsertId()
		if err != nil {
			return ErrStorageUnavailable
		}
		return scanStorageTopUp(c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, id), &out)
	})
	if err != nil {
		return StorageTopUp{}, ErrStorageUnavailable
	}
	return out, nil
}

// FindLatestStorageTopUp returns the newest intent for the exact request key,
// including terminal rows. Completed rows are reused only while their accepted
// quote is still inside the duplicate/retry window.
func (s *Store) FindLatestStorageTopUp(ctx context.Context, registryID int64, batchID [32]byte, days int) (StorageTopUp, bool, error) {
	if s == nil || s.DB == nil || registryID <= 0 || days < 1 {
		return StorageTopUp{}, false, ErrStorageNotFound
	}
	row := s.DB.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups
		where registry_id = ? and batch_id = ? and days = ? order by id desc limit 1`,
		registryID, batchID[:], days)
	var out StorageTopUp
	if err := scanStorageTopUp(row, &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StorageTopUp{}, false, nil
		}
		return StorageTopUp{}, false, ErrStorageUnavailable
	}
	return out, true, nil
}

// GetStorageTopUp reads one logical intent by id.
func (s *Store) GetStorageTopUp(ctx context.Context, id int64) (StorageTopUp, error) {
	if s == nil || s.DB == nil || id <= 0 {
		return StorageTopUp{}, ErrStorageNotFound
	}
	var out StorageTopUp
	if err := scanStorageTopUp(s.DB.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, id), &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StorageTopUp{}, ErrStorageNotFound
		}
		return StorageTopUp{}, ErrStorageUnavailable
	}
	return out, nil
}

// ReserveStorageTopUpApproveOperation atomically binds one exact approve row to
// a quoted intent before the executor runs. A retry returns the already-bound
// row, never the registry's latest matching step.
func (s *Store) ReserveStorageTopUpApproveOperation(ctx context.Context, id int64) (StorageTopUp, ChainOperation, error) {
	var row StorageTopUp
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := scanStorageTopUp(c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, id), &row); err != nil {
			return ErrStorageNotFound
		}
		if row.Stage == storageTopUpStageApproveReserved && row.ApproveOperationID != nil {
			if err := getChainOperation(ctx, c, *row.ApproveOperationID, &op); err != nil {
				return ErrStorageUnavailable
			}
			return nil
		}
		if row.Stage != storageTopUpStageQuoted {
			return ErrStorageConflict
		}
		reserved, err := reserveChainOperationTx(ctx, c, row.RegistryID, ChainOperationKindTopUp, ChainOperationStepApprove, "topup", row.ID, s.nowUTC())
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update storage_topups
			set stage = ?, approve_operation_id = ?, updated_at = ?
			where id = ? and stage = ? and approve_operation_id is null`,
			storageTopUpStageApproveReserved, reserved.ID, s.nowUTC().Format(time.RFC3339Nano), row.ID, storageTopUpStageQuoted)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		op = reserved
		return scanStorageTopUp(c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, row.ID), &row)
	})
	if err != nil {
		return StorageTopUp{}, ChainOperation{}, err
	}
	return row, op, nil
}

// ReserveStorageTopUpTopUpOperation binds the exact topUp row after its approve
// step is confirmed. Repeating the call returns the same bound row.
func (s *Store) ReserveStorageTopUpTopUpOperation(ctx context.Context, id int64) (StorageTopUp, ChainOperation, error) {
	var row StorageTopUp
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := scanStorageTopUp(c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, id), &row); err != nil {
			return ErrStorageNotFound
		}
		if row.Stage == storageTopUpStageTopUpReserved && row.TopUpOperationID != nil {
			if err := getChainOperation(ctx, c, *row.TopUpOperationID, &op); err != nil {
				return ErrStorageUnavailable
			}
			return nil
		}
		if row.Stage != storageTopUpStageApproved || row.ApproveOperationID == nil {
			return ErrStorageConflict
		}
		reserved, err := reserveChainOperationTx(ctx, c, row.RegistryID, ChainOperationKindTopUp, ChainOperationStepTopUp, "topup", row.ID, s.nowUTC())
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update storage_topups
			set stage = ?, topup_operation_id = ?, updated_at = ?
			where id = ? and stage = ? and topup_operation_id is null`,
			storageTopUpStageTopUpReserved, reserved.ID, s.nowUTC().Format(time.RFC3339Nano), row.ID, storageTopUpStageApproved)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		op = reserved
		return scanStorageTopUp(c.QueryRowContext(ctx, `select `+storageTopUpColumns+` from storage_topups where id = ?`, row.ID), &row)
	})
	if err != nil {
		return StorageTopUp{}, ChainOperation{}, err
	}
	return row, op, nil
}

// MarkStorageTopUpApproved records the confirmed approve operation. Repeating it
// is idempotent; regressing a more advanced stage is refused.
func (s *Store) MarkStorageTopUpApproved(ctx context.Context, id, operationID int64, now time.Time) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var stage string
		var bound sql.NullInt64
		if err := c.QueryRowContext(ctx, `select stage, approve_operation_id from storage_topups where id = ?`, id).Scan(&stage, &bound); err != nil {
			return ErrStorageNotFound
		}
		if !bound.Valid || bound.Int64 != operationID {
			return ErrStorageConflict
		}
		if stage != storageTopUpStageApproveReserved {
			switch stage {
			case storageTopUpStageApproved, storageTopUpStageTopUpReserved, storageTopUpStageConfirmed, storageTopUpStageCompleted:
				return nil
			default:
				return ErrStorageConflict
			}
		}
		res, err := c.ExecContext(ctx, `update storage_topups
			set stage = ?, updated_at = ?
			where id = ? and stage = ? and approve_operation_id = ?`, storageTopUpStageApproved,
			now.UTC().Format(time.RFC3339Nano), id, storageTopUpStageApproveReserved, operationID)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		return nil
	})
}

// ConfirmStorageTopUp atomically records top-up confirmation and the cumulative
// resulting expiry: max(existing expiry, now) + purchased duration. Repeating it
// returns the already-persisted target and never adds the duration twice.
func (s *Store) ConfirmStorageTopUp(ctx context.Context, id, operationID int64, days int, now time.Time) (time.Time, error) {
	var target time.Time
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var stage string
		var registryID int64
		var batchID []byte
		var resulting sql.NullString
		if err := c.QueryRowContext(ctx, `select stage, registry_id, batch_id, resulting_expiry_at
			from storage_topups where id = ?`, id).Scan(&stage, &registryID, &batchID, &resulting); err != nil {
			return ErrStorageNotFound
		}
		if resulting.Valid {
			parsed, err := time.Parse(time.RFC3339Nano, resulting.String)
			if err != nil {
				return ErrStorageUnavailable
			}
			target = parsed
			if stage == storageTopUpStageConfirmed || stage == storageTopUpStageCompleted {
				return nil
			}
		}
		if stage != storageTopUpStageTopUpReserved {
			return ErrStorageConflict
		}
		var boundTopUp sql.NullInt64
		if err := c.QueryRowContext(ctx, `select topup_operation_id from storage_topups where id = ?`, id).Scan(&boundTopUp); err != nil {
			return ErrStorageNotFound
		}
		if !boundTopUp.Valid || boundTopUp.Int64 != operationID {
			return ErrStorageConflict
		}
		var expires sql.NullString
		if err := c.QueryRowContext(ctx, `select expires_at from stamp_batches where registry_id = ? and batch_id = ?`,
			registryID, batchID).Scan(&expires); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrStorageNotFound
			}
			return ErrStorageUnavailable
		}
		base := now.UTC()
		if expires.Valid {
			existing, err := time.Parse(time.RFC3339, expires.String)
			if err != nil {
				return ErrStorageUnavailable
			}
			if existing.After(base) {
				base = existing
			}
		}
		computed, err := addStorageDays(base, days)
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update storage_topups
			set stage = ?, resulting_expiry_at = ?, updated_at = ?
			where id = ? and stage = ? and topup_operation_id = ?`, storageTopUpStageConfirmed,
			computed.UTC().Format(time.RFC3339Nano), now.UTC().Format(time.RFC3339Nano), id, storageTopUpStageTopUpReserved, operationID)
		if err != nil {
			return ErrStorageUnavailable
		}
		n, _ := res.RowsAffected()
		if n != 1 {
			return ErrStorageConflict
		}
		target = computed
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	return target, nil
}

// CompleteStorageTopUp marks the expiry commit finished. It is idempotent.
func (s *Store) CompleteStorageTopUp(ctx context.Context, id int64, now time.Time) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		res, err := c.ExecContext(ctx, `update storage_topups set stage = ?, updated_at = ?
			where id = ? and stage = ?`, storageTopUpStageCompleted, now.UTC().Format(time.RFC3339Nano), id, storageTopUpStageConfirmed)
		if err != nil {
			return ErrStorageUnavailable
		}
		n, _ := res.RowsAffected()
		if n == 1 {
			return nil
		}
		var stage string
		if err := c.QueryRowContext(ctx, `select stage from storage_topups where id = ?`, id).Scan(&stage); err != nil {
			return ErrStorageNotFound
		}
		if stage == storageTopUpStageCompleted {
			return nil
		}
		return ErrStorageConflict
	})
}

// FailStorageTopUp closes a logical top-up only before any top-up receipt was
// recorded. A confirmed operation is always resumable to expiry completion.
func (s *Store) FailStorageTopUp(ctx context.Context, id int64, now time.Time) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		res, err := c.ExecContext(ctx, `update storage_topups
			set stage = ?, failure_reason = 'chain transaction failed', updated_at = ?
			where id = ? and stage in (?, ?, ?)`, storageTopUpStageFailed, now.UTC().Format(time.RFC3339Nano), id,
			storageTopUpStageApproveReserved, storageTopUpStageApproved, storageTopUpStageTopUpReserved)
		if err != nil {
			return ErrStorageUnavailable
		}
		n, _ := res.RowsAffected()
		if n == 1 {
			return nil
		}
		var stage string
		if err := c.QueryRowContext(ctx, `select stage from storage_topups where id = ?`, id).Scan(&stage); err != nil {
			return ErrStorageNotFound
		}
		if stage == storageTopUpStageFailed {
			return nil
		}
		return ErrStorageConflict
	})
}

func addStorageDays(base time.Time, days int) (time.Time, error) {
	if days < 1 || days > maxTopUpDays {
		return time.Time{}, ErrStorageInvalid
	}
	duration := time.Duration(days) * 24 * time.Hour
	target := base.Add(duration)
	if target.Sub(base) != duration || target.Year() > 9999 || target.Year() < 1 {
		return time.Time{}, ErrStorageInvalid
	}
	return target, nil
}

func scanRepositoryCreate(row scanRow, out *RepositoryCreate) error {
	var size, duration, depth, approveGas, createGas sql.NullInt64
	var redundancy, initialText, totalText, gasText, feeCapText, tipCapText, quoteText sql.NullString
	var batchID, nonce []byte
	var approveID, createID sql.NullInt64
	var createdText, updatedText string
	if err := row.Scan(&out.ID, &out.RegistryID, &out.Name, &out.Mode, &size, &duration,
		&redundancy, &out.Stage, &batchID, &nonce, &approveID, &createID,
		&depth, &initialText, &totalText, &gasText, &approveGas, &createGas,
		&feeCapText, &tipCapText, &quoteText, &createdText, &updatedText); err != nil {
		return err
	}
	if size.Valid {
		out.SizeBytes = size.Int64
	}
	if duration.Valid {
		out.DurationDays = int(duration.Int64)
	}
	if redundancy.Valid {
		out.Redundancy = redundancy.String
	}
	if batchID != nil {
		if len(batchID) != 32 {
			return ErrStorageUnavailable
		}
		var b [32]byte
		copy(b[:], batchID)
		out.BatchID = &b
	}
	if nonce != nil {
		if len(nonce) != 32 {
			return ErrStorageUnavailable
		}
		var n [32]byte
		copy(n[:], nonce)
		out.BatchNonce = &n
	}
	if approveID.Valid {
		v := approveID.Int64
		out.ApproveOperationID = &v
	}
	if createID.Valid {
		v := createID.Int64
		out.CreateOperationID = &v
	}
	if depth.Valid {
		if depth.Int64 < 17 || depth.Int64 > 40 {
			return ErrStorageUnavailable
		}
		out.Depth = uint8(depth.Int64)
	}
	if initialText.Valid {
		v, ok := new(big.Int).SetString(initialText.String, 10)
		if !ok || v.Sign() <= 0 {
			return ErrStorageUnavailable
		}
		out.InitialBalancePerChunk = v
	}
	if totalText.Valid {
		v, ok := new(big.Int).SetString(totalText.String, 10)
		if !ok || v.Sign() <= 0 {
			return ErrStorageUnavailable
		}
		out.TotalBZZ = v
	}
	if gasText.Valid {
		v, ok := new(big.Int).SetString(gasText.String, 10)
		if !ok || v.Sign() < 0 {
			return ErrStorageUnavailable
		}
		out.NativeGasCost = v
	}
	if approveGas.Valid {
		out.ApproveGas = uint64(approveGas.Int64)
	}
	if createGas.Valid {
		out.CreateGas = uint64(createGas.Int64)
	}
	if feeCapText.Valid {
		v, ok := new(big.Int).SetString(feeCapText.String, 10)
		if !ok || v.Sign() <= 0 {
			return ErrStorageUnavailable
		}
		out.GasFeeCap = v
	}
	if tipCapText.Valid {
		v, ok := new(big.Int).SetString(tipCapText.String, 10)
		if !ok || v.Sign() <= 0 {
			return ErrStorageUnavailable
		}
		out.GasTipCap = v
	}
	if quoteText.Valid {
		v, err := time.Parse(time.RFC3339Nano, quoteText.String)
		if err != nil {
			return ErrStorageUnavailable
		}
		out.QuoteExpiresAt = &v
	}
	var err error
	if out.CreatedAt, err = time.Parse(time.RFC3339Nano, createdText); err != nil {
		return ErrStorageUnavailable
	}
	if out.UpdatedAt, err = time.Parse(time.RFC3339Nano, updatedText); err != nil {
		return ErrStorageUnavailable
	}
	return nil
}

func (s *Store) FindActiveRepositoryCreate(ctx context.Context, registryID int64, name string) (RepositoryCreate, bool, error) {
	if s == nil || s.DB == nil || registryID <= 0 || name == "" {
		return RepositoryCreate{}, false, ErrStorageNotFound
	}
	row := s.DB.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates
		where registry_id = ? and name = ? and stage not in (?, ?, ?)
		order by id desc limit 1`, registryID, name, repositoryCreateStageCompleted, repositoryCreateStageFailed, repositoryCreateStageConflict)
	var out RepositoryCreate
	if err := scanRepositoryCreate(row, &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return RepositoryCreate{}, false, nil
		}
		return RepositoryCreate{}, false, ErrStorageUnavailable
	}
	return out, true, nil
}

// CreateOrResumeRepositoryCreate atomically claims a repository name. Dedicated
// intents already carry their quote and nonce; management intents carry the
// default batch.
func (s *Store) CreateOrResumeRepositoryCreate(ctx context.Context, intent RepositoryCreate, now time.Time) (RepositoryCreate, error) {
	var out RepositoryCreate
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		row := c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates
			where registry_id = ? and name = ? and stage not in (?, ?, ?)
			order by id desc limit 1`, intent.RegistryID, intent.Name, repositoryCreateStageCompleted, repositoryCreateStageFailed, repositoryCreateStageConflict)
		if err := scanRepositoryCreate(row, &out); err == nil {
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return ErrStorageUnavailable
		}
		nowText := now.UTC().Format(time.RFC3339Nano)
		var batch, nonce any
		if intent.BatchID != nil {
			batch = intent.BatchID[:]
		}
		if intent.BatchNonce != nil {
			nonce = intent.BatchNonce[:]
		}
		var size, duration, depth, approveGas, createGas any
		if intent.Mode == "dedicated" {
			size, duration = intent.SizeBytes, intent.DurationDays
			if intent.BatchNonce != nil {
				depth = int(intent.Depth)
				approveGas, createGas = int64(intent.ApproveGas), int64(intent.CreateGas)
			}
		}
		var initial, total, gas, feeCap, tipCap, quote any
		if intent.InitialBalancePerChunk != nil {
			initial = intent.InitialBalancePerChunk.String()
		}
		if intent.TotalBZZ != nil {
			total = intent.TotalBZZ.String()
		}
		if intent.NativeGasCost != nil {
			gas = intent.NativeGasCost.String()
		}
		if intent.GasFeeCap != nil {
			feeCap = intent.GasFeeCap.String()
		}
		if intent.GasTipCap != nil {
			tipCap = intent.GasTipCap.String()
		}
		if intent.QuoteExpiresAt != nil {
			quote = intent.QuoteExpiresAt.UTC().Format(time.RFC3339Nano)
		}
		res, err := c.ExecContext(ctx, `insert into repository_creates
			(registry_id, name, mode, size_bytes, duration_days, redundancy, stage,
			 batch_id, batch_nonce, depth, initial_balance_per_chunk, total_bzz,
			 native_gas_cost, approve_gas, create_gas, gas_fee_cap, gas_tip_cap,
			 quote_expires_at, created_at, updated_at)
			values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			intent.RegistryID, intent.Name, intent.Mode, size, duration, nullString(intent.Redundancy),
			repositoryCreateStageReserved, batch, nonce, depth, initial, total, gas,
			approveGas, createGas, feeCap, tipCap, quote, nowText, nowText)
		if err != nil {
			row := c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates
				where registry_id = ? and name = ? and stage not in (?, ?, ?)
				order by id desc limit 1`, intent.RegistryID, intent.Name, repositoryCreateStageCompleted, repositoryCreateStageFailed, repositoryCreateStageConflict)
			if scanRepositoryCreate(row, &out) == nil {
				return nil
			}
			return ErrStorageConflict
		}
		id, err := res.LastInsertId()
		if err != nil {
			return ErrStorageUnavailable
		}
		return scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, id), &out)
	})
	if err != nil {
		if errors.Is(err, ErrStorageConflict) {
			return RepositoryCreate{}, ErrStorageConflict
		}
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	return out, nil
}

// FindLatestRepositoryCreate returns the newest intent for a name, including
// terminal rows, so a completed purchase can be replayed without re-buying.
func (s *Store) FindLatestRepositoryCreate(ctx context.Context, registryID int64, name string) (RepositoryCreate, bool, error) {
	if s == nil || s.DB == nil || registryID <= 0 || name == "" {
		return RepositoryCreate{}, false, ErrStorageNotFound
	}
	row := s.DB.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates
		where registry_id = ? and name = ? order by id desc limit 1`, registryID, name)
	var out RepositoryCreate
	if err := scanRepositoryCreate(row, &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return RepositoryCreate{}, false, nil
		}
		return RepositoryCreate{}, false, ErrStorageUnavailable
	}
	return out, true, nil
}

// GetRepositoryCreate reads one durable repository intent by id.
func (s *Store) GetRepositoryCreate(ctx context.Context, id int64) (RepositoryCreate, error) {
	if s == nil || s.DB == nil || id <= 0 {
		return RepositoryCreate{}, ErrStorageNotFound
	}
	var out RepositoryCreate
	if err := scanRepositoryCreate(s.DB.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, id), &out); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return RepositoryCreate{}, ErrStorageNotFound
		}
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	return out, nil
}

// BindRepositoryQuote fills the exact accepted quote/nonce on a claimed
// dedicated reservation. The first writer wins; later callers read that row.
func (s *Store) BindRepositoryQuote(ctx context.Context, id int64, intent RepositoryCreate, now time.Time) (RepositoryCreate, error) {
	if intent.BatchNonce == nil || intent.TotalBZZ == nil || intent.InitialBalancePerChunk == nil ||
		intent.NativeGasCost == nil || intent.GasFeeCap == nil || intent.GasTipCap == nil || intent.QuoteExpiresAt == nil {
		return RepositoryCreate{}, ErrStorageInvalid
	}
	var out RepositoryCreate
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		res, err := c.ExecContext(ctx, `update repository_creates
			set batch_nonce = ?, depth = ?, initial_balance_per_chunk = ?, total_bzz = ?,
				native_gas_cost = ?, approve_gas = ?, create_gas = ?, gas_fee_cap = ?,
				gas_tip_cap = ?, quote_expires_at = ?, updated_at = ?
			where id = ? and mode = 'dedicated' and stage = ? and quote_expires_at is null and batch_nonce is null`,
			intent.BatchNonce[:], int(intent.Depth), intent.InitialBalancePerChunk.String(), intent.TotalBZZ.String(),
			intent.NativeGasCost.String(), int64(intent.ApproveGas), int64(intent.CreateGas), intent.GasFeeCap.String(),
			intent.GasTipCap.String(), intent.QuoteExpiresAt.UTC().Format(time.RFC3339Nano),
			now.UTC().Format(time.RFC3339Nano), id, repositoryCreateStageReserved)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			var stage string
			var quote sql.NullString
			if err := c.QueryRowContext(ctx, `select stage, quote_expires_at from repository_creates where id = ?`, id).Scan(&stage, &quote); err != nil {
				return ErrStorageNotFound
			}
			if stage == repositoryCreateStageReserved && quote.Valid {
				// Another writer bound this exact reservation first.
			} else if stage == repositoryCreateStageReserved {
				return ErrStorageConflict
			}
		}
		return scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, id), &out)
	})
	if err != nil {
		return RepositoryCreate{}, err
	}
	return out, nil
}

// ReserveRepositoryApproveOperation binds the exact approve row before the
// executor runs. A retry returns the same binding.
func (s *Store) ReserveRepositoryApproveOperation(ctx context.Context, id int64) (RepositoryCreate, ChainOperation, error) {
	var row RepositoryCreate
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, id), &row); err != nil {
			return ErrStorageNotFound
		}
		if row.Stage == repositoryCreateStageApproveReserved && row.ApproveOperationID != nil {
			if err := getChainOperation(ctx, c, *row.ApproveOperationID, &op); err != nil {
				return ErrStorageUnavailable
			}
			return nil
		}
		if row.Stage != repositoryCreateStageReserved || row.Mode != "dedicated" || row.QuoteExpiresAt == nil || row.BatchNonce == nil {
			return ErrStorageConflict
		}
		reserved, err := reserveChainOperationTx(ctx, c, row.RegistryID, ChainOperationKindBuy, ChainOperationStepApprove, "repository", row.ID, s.nowUTC())
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update repository_creates
			set stage = ?, approve_operation_id = ?, updated_at = ?
			where id = ? and mode = 'dedicated' and stage = ? and approve_operation_id is null`,
			repositoryCreateStageApproveReserved, reserved.ID, s.nowUTC().Format(time.RFC3339Nano), row.ID, repositoryCreateStageReserved)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		op = reserved
		return scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, row.ID), &row)
	})
	if err != nil {
		return RepositoryCreate{}, ChainOperation{}, err
	}
	return row, op, nil
}

// ReserveRepositoryCreateOperation binds the exact createBatch row after its
// approve step is confirmed.
func (s *Store) ReserveRepositoryCreateOperation(ctx context.Context, id int64) (RepositoryCreate, ChainOperation, error) {
	var row RepositoryCreate
	var op ChainOperation
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if err := scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, id), &row); err != nil {
			return ErrStorageNotFound
		}
		if row.Stage == repositoryCreateStageCreateReserved && row.CreateOperationID != nil {
			if err := getChainOperation(ctx, c, *row.CreateOperationID, &op); err != nil {
				return ErrStorageUnavailable
			}
			return nil
		}
		if row.Stage != repositoryCreateStageApproved || row.ApproveOperationID == nil || row.Mode != "dedicated" {
			return ErrStorageConflict
		}
		reserved, err := reserveChainOperationTx(ctx, c, row.RegistryID, ChainOperationKindBuy, ChainOperationStepCreate, "repository", row.ID, s.nowUTC())
		if err != nil {
			return err
		}
		res, err := c.ExecContext(ctx, `update repository_creates
			set stage = ?, create_operation_id = ?, updated_at = ?
			where id = ? and mode = 'dedicated' and stage = ? and create_operation_id is null`,
			repositoryCreateStageCreateReserved, reserved.ID, s.nowUTC().Format(time.RFC3339Nano), row.ID, repositoryCreateStageApproved)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		op = reserved
		return scanRepositoryCreate(c.QueryRowContext(ctx, `select `+repositoryCreateColumns+` from repository_creates where id = ?`, row.ID), &row)
	})
	if err != nil {
		return RepositoryCreate{}, ChainOperation{}, err
	}
	return row, op, nil
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func (s *Store) MarkRepositoryApproved(ctx context.Context, id, operationID int64, now time.Time) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var stage string
		var bound sql.NullInt64
		if err := c.QueryRowContext(ctx, `select stage, approve_operation_id from repository_creates where id = ?`, id).Scan(&stage, &bound); err != nil {
			return ErrStorageNotFound
		}
		if !bound.Valid || bound.Int64 != operationID {
			return ErrStorageConflict
		}
		if stage != repositoryCreateStageApproveReserved {
			switch stage {
			case repositoryCreateStageApproved, repositoryCreateStageCreateReserved, repositoryCreateStagePersisted, repositoryCreateStagePending, repositoryCreateStageCompleted:
				return nil
			default:
				return ErrStorageConflict
			}
		}
		res, err := c.ExecContext(ctx, `update repository_creates set stage = ?, updated_at = ?
			where id = ? and stage = ? and approve_operation_id = ?`,
			repositoryCreateStageApproved, now.UTC().Format(time.RFC3339Nano), id, repositoryCreateStageApproveReserved, operationID)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		return nil
	})
}

// CommitRepositoryCreateBatch atomically records the purchased batch and moves
// the intent forward, so a retry can publish without a second purchase.
func (s *Store) CommitRepositoryCreateBatch(ctx context.Context, id, operationID int64, created *chainpkg.BatchCreated, now time.Time) error {
	if created == nil || created.BatchID == ([32]byte{}) {
		return ErrStorageInvalid
	}
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var registryID int64
		var stage string
		var existing []byte
		if err := c.QueryRowContext(ctx, `select registry_id, stage, batch_id from repository_creates where id = ?`, id).
			Scan(&registryID, &stage, &existing); err != nil {
			return ErrStorageNotFound
		}
		if len(existing) == 32 {
			if string(existing) != string(created.BatchID[:]) {
				return ErrStorageConflict
			}
			return nil
		}
		if stage != repositoryCreateStageCreateReserved {
			return ErrStorageConflict
		}
		var bound sql.NullInt64
		if err := c.QueryRowContext(ctx, `select create_operation_id from repository_creates where id = ?`, id).Scan(&bound); err != nil {
			return ErrStorageNotFound
		}
		if !bound.Valid || bound.Int64 != operationID {
			return ErrStorageConflict
		}
		if err := ensureStampBatchRow(ctx, c, registryID, created, now); err != nil {
			return ErrStorageUnavailable
		}
		res, err := c.ExecContext(ctx, `update repository_creates
			set stage = ?, batch_id = ?, updated_at = ?
			where id = ? and stage = ? and create_operation_id = ? and batch_id is null`,
			repositoryCreateStagePersisted, created.BatchID[:], now.UTC().Format(time.RFC3339Nano),
			id, repositoryCreateStageCreateReserved, operationID)
		if err != nil {
			return ErrStorageUnavailable
		}
		n, _ := res.RowsAffected()
		if n != 1 {
			return ErrStorageConflict
		}
		return nil
	})
}

func (s *Store) MarkRepositoryPendingIndex(ctx context.Context, id int64, now time.Time) error {
	return s.updateRepositoryStage(ctx, id, repositoryCreateStagePending, now, []string{
		repositoryCreateStageReserved, repositoryCreateStagePersisted, repositoryCreateStagePending,
	}, nil)
}

func (s *Store) CompleteRepositoryCreate(ctx context.Context, id int64, now time.Time) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var stage string
		if err := c.QueryRowContext(ctx, `select stage from repository_creates where id = ?`, id).Scan(&stage); err != nil {
			return ErrStorageNotFound
		}
		if stage == repositoryCreateStageCompleted {
			return nil
		}
		if stage != repositoryCreateStagePending {
			return ErrStorageConflict
		}
		nowText := now.UTC().Format(time.RFC3339Nano)
		res, err := c.ExecContext(ctx, `update repository_creates
			set stage = ?, completed_at = ?, updated_at = ?
			where id = ? and stage = ?`, repositoryCreateStageCompleted, nowText, nowText, id, repositoryCreateStagePending)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		return nil
	})
}

func (s *Store) FailRepositoryCreate(ctx context.Context, id int64, conflict bool, now time.Time) error {
	stage := repositoryCreateStageFailed
	allowed := []string{
		repositoryCreateStageReserved, repositoryCreateStageApproveReserved,
		repositoryCreateStageApproved, repositoryCreateStageCreateReserved,
	}
	if conflict {
		stage = repositoryCreateStageConflict
		allowed = []string{
			repositoryCreateStageReserved, repositoryCreateStageApproveReserved,
			repositoryCreateStageApproved, repositoryCreateStageCreateReserved,
			repositoryCreateStagePersisted, repositoryCreateStagePending,
		}
	}
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var current string
		if err := c.QueryRowContext(ctx, `select stage from repository_creates where id = ?`, id).Scan(&current); err != nil {
			return ErrStorageNotFound
		}
		if current == stage {
			return nil
		}
		permitted := false
		for _, candidate := range allowed {
			if current == candidate {
				permitted = true
				break
			}
		}
		if !permitted {
			return ErrStorageConflict
		}
		nowText := now.UTC().Format(time.RFC3339Nano)
		var reason any
		if stage == repositoryCreateStageFailed {
			reason = "chain transaction failed"
		}
		res, err := c.ExecContext(ctx, `update repository_creates
			set stage = ?, failure_reason = ?, completed_at = null, updated_at = ?
			where id = ? and stage = ?`, stage, reason, nowText, id, current)
		if err != nil {
			return ErrStorageUnavailable
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrStorageConflict
		}
		return nil
	})
}

func (s *Store) updateRepositoryStage(ctx context.Context, id int64, target string, now time.Time, allowed []string, extra func(*sql.Conn, context.Context) error) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		var stage string
		if err := c.QueryRowContext(ctx, `select stage from repository_creates where id = ?`, id).Scan(&stage); err != nil {
			return ErrStorageNotFound
		}
		if stage == target {
			return nil
		}
		permitted := false
		for _, a := range allowed {
			if stage == a {
				permitted = true
				break
			}
		}
		if !permitted {
			return ErrStorageConflict
		}
		if _, err := c.ExecContext(ctx, `update repository_creates set stage = ?, updated_at = ? where id = ?`,
			target, now.UTC().Format(time.RFC3339Nano), id); err != nil {
			return ErrStorageUnavailable
		}
		if extra != nil {
			if err := extra(c, ctx); err != nil {
				return ErrStorageUnavailable
			}
		}
		return nil
	})
}
