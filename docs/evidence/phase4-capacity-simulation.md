# Phase 4 — capacity simulation and quote engine evidence (Task 4.2)

Date: 2026-10-18 (UTC, host macOS, Go 1.27.1)
Package: `internal/controlplane/quote`
Scope: pure local deterministic simulation and pure quote arithmetic. **No RPC,
Bee node, wallet, SMTP, deployment, purchase, signing, broadcasting,
credentials, or network access.**

## 1. What the simulation models

Bee's postage batch at depth `d` partitions addresses into `2^BucketDepth`
collision buckets (`BucketDepth = chain.BucketDepth = 16`, pinned by Task 4.1).
A bucket is the big-endian top 16 address bits. The controller-verified Bee
v2.8.2 source is exactly:

```
binary.BigEndian.Uint32(addr.Bytes()[:4]) >> (32 - depth)   // pkg/postage/stampissuer.go:384-385
```

With `depth = BucketDepth = 16` this is `binary.BigEndian.Uint32(addr[:4]) >> 16`,
the top 16 bits — exactly what `simulateUsableSlots` uses.

At depth 20 each bucket has `2^(20-16) = 16` slots. The simulator generates
identity addresses, reserves them into their bucket, and stops **immediately
before** the address that would require slot 17 in any bucket. The count of
successful reservations in a trial is the usable-slot sample.

## 2. Exact command, seed, PRNG, trials

```
go test ./internal/controlplane/quote/ -run 'TestCapacity|TestPinned' -count=1 -v
```

- **PRNG**: Go standard library `math/rand` with `rand.New(rand.NewSource(seed))`
  (`rngSource`, the deterministic ALFG source; not the auto-seeded global).
- **Seed**: `0x5EEDC0DE` (`simulationSeed` in `capacity.go`).
- **Independent trials**: 512 (`simulationTrials`), meeting the 512-trial floor.
- **Depth**: 20 (`simulationDepth`).
- **Address generation**: a full 32-byte identity address per reservation via
  `rng.Read`; the bucket uses the first four bytes.

## 3. Distribution (fixed seed, 512 trials)

```
depth=20 trials=512 min=211219 p1=228792 p5=254351 p50=311392 p95=352239 max=377591 mean=308317
```

Percentiles use the nearest-rank definition `rank = ceil(p/100 * n)`.

## 4. Chosen conservative fraction

Utilization of a trial is `usableSlots / 2^20`. The pinned constant is the p1
utilization rounded down to whole basis points:

```
pinnedUtilizationBPS = floor(228792 * 10000 / 1048576) = 2181  (21.81%)
```

Stamped-chunk capacity at depth `d` (checked integer arithmetic):

```
capacityAtDepth(d) = floor(2^d * 2181 / 10000)
```

The reproducibility test `TestPinnedFractionMatchesSimulation` recomputes the
complete fixed-seed sample, recomputes the distribution, and derives `2181` — it
does not read a copied constant. `TestCapacityAtDepthFormula` independently
recomputes `floor(2^d*2181/10000)` for every depth 17..40.

## 5. Redundancy and depth formulas

- NONE: `requiredStampedChunks = dataChunks`.
- MEDIUM (Bee full-intermediate-chunk ratio, 95 data + 9 parity = 104):
  - `requiredStampedChunks = ceil(dataChunks * 104 / 95)`
  - `UsableBytes = floor(capacityAtDepth(d) * 95 / 104) * 4096`
- `dataChunks = ceil(SizeBytes / 4096)`.
- Depth selection: smallest `d` in 17..40 with `capacityAtDepth(d) >= requiredStampedChunks`;
  requests beyond depth 40 return `ErrCapacityExceeded`.

## 6. Economics and gas formulas

- `blocksForDuration = ceil(Duration / BlockTime)`.
- `InitialBalancePerChunk = max(LastPrice*blocksForDuration, LastPrice*MinimumValidityBlocks + 1)`.
- `TotalBZZ = InitialBalancePerChunk * 2^Depth`.
- `NativeGasCost = ceil((ApproveGas+CreateGas) * GasPrice * (10000+GasMarginBPS) / 10000)`.
- Economics are stale when `now >= observedAt + quoteTTL`; `ValidUntil = observedAt + quoteTTL`.
- All `big.Int` inputs are cloned before arithmetic; all outputs are fresh values.

## 7. Limitations (honest)

- This is a **local deterministic simulation**, not a Bee-network test. It
  reproduces Bee's documented bucket/index reservation rule, not a live node.
- The fraction is **depth-independent** by ruling: it is measured at depth 20
  and applied to depths 17..40.
- **Root-replica overhead is out of scope** for Task 4.2; the approved v1 quote
  model names erasure overhead only.
- The fraction is a conservative p1 estimate from 512 fixed-seed trials; it is
  reproducible, not a proof of worst-case behavior.
