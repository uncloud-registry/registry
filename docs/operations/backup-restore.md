# Backup and restore (v1)

Backup, verification, and restore are implemented by three scripts in
`scripts/operations/`:

| Script | Purpose |
|--------|---------|
| `backup.sh` | consistent, deterministic backup of both SQLite databases + staging spool + deployment config + key-version metadata |
| `verify-backup.sh` | independent verification: manifest, SHA-256 checksums, SQLite `integrity_check`, schema versions, secret-identifier accounting, deployment config presence |
| `restore.sh` | restore into an ISOLATED destination, checksums first, restrictive permissions, migration/readiness checks, no live-deployment overwrite without `--yes` |

All three run `bash -n`-clean, use only `bash`, `python3` (stdlib), and
machine `tar`/`sqlite3`, and never print secret **values** — only
identifiers and presence.

## What a backup contains

A backup is a directory `backups/<label>/` (label defaults to
`uncloud-registry-backup-<UTC timestamp>`):

```text
manifest.json       index: file list, schema versions, key-version metadata,
                    required-secret accounting, state summary (sorted keys)
SHA256SUMS          sorted SHA-256 checksums of every archived file
controlplane.db     consistent SQLite snapshot (VACUUM INTO — transactional
                    point-in-time copy, online-backup mechanism)
staging.db          consistent SQLite snapshot (same method; WAL included)
spool.tar           deterministic archive of the staging spool directory
                    (sorted path list, owner-only entries)
compose.yaml        the deployment configuration at backup time
key-versions.json   master-key current/loaded versions + registry-JWKS kid
                    set — identifiers only, never key bytes
EXCLUDED.list       identifiers of secrets deliberately NOT in the archive
```

### Deliberately excluded (never inside an unencrypted backup by default)

- `master.json` — the master key. Adding it is an explicit, discouraged
  opt-in: `--include-master-key` (only justified when the archive itself is
  encrypted at rest by your storage/transport layer). Without the flag the
  archive records that it is excluded and verification enforces the
  accounting.
- `internal-secret.txt`, `internal-key.pem`, `registry-jwks.json`,
  `bee-password.txt` — credential files, restored out-of-band.
- `.env` — carries `CONTROLPLANE_TOKEN_SECRET` and
  `CONTROLPLANE_REGISTRY_ED25519_KEY`; never archived.

The operator keeps these in the live secrets directory and/or a secret
manager. `verify-backup.sh --secrets-dir <dir>` confirms the live copies
exist (presence + owner-only mode) so a restore is not blocked on discovery
after the fact.

### Why `VACUUM INTO`

`VACUUM INTO` is the SQLite online-backup API: it produces a transactional
point-in-time copy even while writers are active and never disturbs the
live database or its WAL. The script also issues a PASSIVE WAL checkpoint
first to narrow the snapshot window. The staging spool is archived as a
sorted tar; because staging startup reconciliation is idempotent and
session-keyed (see `internal/staging/service.go`), a (rare) spool/DB skew
from files changing between the two snapshots is healed at first boot after
restore — the DBs themselves are always internally consistent.

### Determinism and idempotency

File names are fixed, the spool path list is sorted, `SHA256SUMS` and
manifest keys are sorted; re-running with the same label requires `--force`
and produces byte-identical output except the manifest's `created_at`. Two
consecutive runs in the drill (`docs/evidence/phase-5-recovery.md`) produced
identical `SHA256SUMS` and manifests (modulo `created_at`) — verified.

## Creating a backup

```bash
# from the deployment root (defaults mirror the Task 24 layout):
bash scripts/operations/backup.sh \
  --deploy-dir <deployment> --secrets-dir <deployment>/.secrets

# or with explicit paths (any layout, e.g. paths extracted from the volumes):
bash scripts/operations/backup.sh \
  --controlplane-db /var/lib/uncloud-registry/controlplane.db \
  --staging-db      /var/lib/uncloud-registry/staging.db \
  --staging-root    /var/lib/uncloud-registry/spool \
  --compose-file    <deployment>/compose.yaml \
  --secrets-dir     <deployment>/.secrets \
  --out             <deployment>/backups
```

The script self-verifies with `verify-backup.sh` before reporting success
and refuses `PASS` on any gap.

> **Bee volume.** The Bee keystore, its private key, and postage stamps live
> in the `bee-data` volume, not in the SQLite databases. Back them up with
> a Docker named-volume snapshot (`docker run --rm -v uncloud-registry_bee-data:/src -v $PWD:/dst alpine tar czf /dst/bee-data-<ts>.tgz -C /src .`),
> alongside `bee-password.txt` from the secrets dir. Without the keystore +
> password + stamp batch, feed publication cannot resume after a full
> reinstall.

## Verifying a backup

```bash
bash scripts/operations/verify-backup.sh \
  --backup-dir backups/<label> --secrets-dir <deployment>/.secrets
```

Checks, in order (exit nonzero on any gap, all gaps reported):

1. `manifest.json` + `SHA256SUMS` present and parseable; manifest schema tag.
2. File completeness: every manifest-listed file exists and has a checksum
   entry, and vice versa.
3. SHA-256 re-hash of every file (tamper detection).
4. Control-plane DB `PRAGMA integrity_check == ok`.
5. Staging DB `PRAGMA integrity_check == ok`.
6. Schema versions: `schema_migrations` (control plane) and `staging_schema`
   (staging) inside the archive match the manifest record. The scripts read the
   recorded maximum dynamically, so a newer schema (for example migrations 19
   and 20 for the stamper) verifies without a script change.
7. Secret-identifier accounting: every required secret is either in the
   archive or explicitly excluded (values never read) — plus optional live
   `--secrets-dir` presence/mode confirmation.
8. Deployment config `compose.yaml` present and matching its recorded hash.

## Restoring

`restore.sh` restores into an **isolated destination** and never touches the
live deployment paths:

```bash
# stop the stack first, then:
bash scripts/operations/restore.sh \
  --backup-dir backups/<label> \
  --dest /srv/uncloud-registry-restored \
  --secrets-dir <deployment>/.secrets
```

Ordering enforced by the script:

1. **Checksums first** — the archive must pass `verify-backup.sh` before a
   single byte is restored.
2. **Destination policy** — the destination must be empty; a non-empty
   destination is refused unless `--yes` (operator confirms the deployment
   there is stopped and drained). With `--yes`, the script additionally
   refuses when `lsof` shows a process holding a destination database file
   (a live deployment).
3. **Restrictive permissions** — directories `0700`, databases/keys `0600`,
   config `0644`.
4. **Migration/readiness checks** — on the restored tree, before success:
   `integrity_check` on both DBs, `foreign_key_check` on the control-plane
   DB, schema versions vs manifest, permission audit. The binaries run their
   full migration suite at startup; these checks prove the restored DBs are
   loadable and schema-consistent.
5. **Secrets** — place the excluded files back from the live secrets dir /
   secret manager, then start the stack. Startup validation fails closed on
   any missing or malformed secret.

### Full disaster recovery (fresh host)

```bash
# 1. rebuild the deployment (install.md), stop everything
# 2. restore the data tree
bash scripts/operations/restore.sh --backup-dir <backup> --dest <deployment>/data
# 3. restore the excluded secrets (master.json, internal-*, registry-jwks.json,
#    bee-password.txt) and the .env from your secret manager
# 4. restore the Bee volume snapshot + bee-password.txt
# 5. docker compose --env-file .env up -d --build
# 6. verify: curl /readyz on both services; bash verify-backup.sh on the backup
```

## The reference-stack push/pull drill is deferred (honest status)

The full reference-stack drill — push fixtures, back up a running stack,
destroy a disposable test deployment, restore to a fresh location, restart,
pull the same digests — is **blocked by the Bee feed-publication deferral**:
the reference stack pins Bee 2.8.2 as an isolated light node
(`--full-node=false`, no peers), and a light node cannot pushsync chunks, so
feed publication and feed-dependent pulls never become retrievable
(`docs/compatibility.md` §8). The drill therefore cannot honestly assert a
push/pull round-trip in this phase.

In its place, the backup/restore machinery is exercised against **the real
SQLite databases produced by the real store constructors**
(`controlplane.OpenSQLite`, `staging.NewService`): fixture creation →
backup → verify → destroy → restore into a fresh tree → `integrity_check` →
schema/data equivalence → re-open with the real constructors → feed-key
decrypt. Full output is recorded in `docs/evidence/phase-5-recovery.md`.
The end-to-end stack drill is scheduled with the Phase 4 / real-Bee gate.

## Operational notes

- Schedule backups with the same command you ran manually; keep the newest
  verified archive plus at least one previous generation off-host.
- Verify a backup **before** you need it, and after any off-host transfer
  (checksums are in the archive, so re-running `verify-backup.sh` is enough).
- The master key is not in the archive. A backup without the master key is
  unusable for feed-key decryption — treat `master.json`'s out-of-band copy
  as part of the backup, and test a restore with a real decrypt
  (`key-rotation.md` has the verification commands).
- Consent ladder: `backup.sh` never overwrites an existing label without
  `--force`; `restore.sh` never touches a non-empty destination without
  `--yes`.

## Production stamper restore and predeployment rules

The control-plane database now carries the stamper's durable state
(`stamp_items`, `stamp_floors`, `stamp_clock`, and `stamp_batches.snapshot_seq`
/ `snapshot_ref`). That state encodes the burn rule: a postage slot is never
re-issued and an issued timestamp is never reused. Restore therefore has
non-negotiable rules beyond the generic backup/restore contract above. These
rules apply to the ChunkStore/gateway backend (the local HTTP stamp service);
the Bee-only backend signs feeds itself and has no local stamper state.

### Restore source and the two recovery cases

The stamper's durable state is only meaningful together with the authenticated
remote snapshot head the gateway serves. There are two recovery paths and they
are **not** interchangeable. An arbitrary or older **live** SQLite copy is a
supported source in neither case.

1. **Archive restore, in place — safe only from a quiesced copy.** A
   `backup.sh` archive (`VACUUM INTO`, `verify-backup.sh`-clean) restored to a
   fresh, drained destination is the only supported file-level source, but
   `backup.sh` copies the database **online**: writers can remain active while
   `VACUUM INTO` snapshots it. Head equality is therefore **not** proof that the
   archive is safe. A reservation or timestamp issued **after** the copy was
   taken but **before** the next published snapshot is absent from the archive,
   and if the remote head has not yet advanced the archive's saved cursor can
   still equal that head — so startup sees a matching head and cannot know the
   rows are missing.

   The safe operational condition is a **quiesced source**: drain writers (take
   the datastore offline for the copy), or otherwise prove that no reservation
   has been issued that the archive's saved cursor does not already cover,
   before archiving. Under that condition the archived local state
   (`stamp_items`, `stamp_floors`, `stamp_clock`,
   `stamp_batches.snapshot_seq`/`snapshot_ref`) is complete and reconciles
   exactly.

   Startup enforcement is partial and fails closed only on what it can see: it
   reads the authenticated remote head and **refuses** any detectable
   disagreement (`ErrSnapshotHeadConflict`/`ErrRestoreHeadStale` classes) rather
   than overwriting. It **cannot** detect the quiescence gap above — a head that
   has not advanced carries no record of the missing rows. Never rely on the
   head check alone; a full online archive is a supported source only when the
   operator has enforced quiescence (or verified no pending reservation) at copy
   time. Never restore an older archive expecting it to recover reservations it
   never captured.

2. **Empty-log remote rebuild — partially implemented, not an archive restore.**
   Startup already implements the narrow case of a **pristine** local batch
   (empty reservation log) with an existing authenticated remote head: it
   restores that batch from the head (`Recoverer.RestoreBatch`) and then always
   forces a snapshot, healing a stale head (`ErrRestoreHeadStale`) and making
   the restored tail durable; a pristine batch with **no** head is simply a new
   batch, and a non-pristine batch is force-snapshotted. An unrelated or newer
   head fails closed (`ErrSnapshotHeadConflict`). What remains **deferred** is
   the broader disaster-recovery drill: starting from a fully empty local
   database and rebuilding the entire reference stack end-to-end from the
   authenticated feed. That is tracked with the deferred reference-stack drill
   and is **not** achieved by restoring a full database archive; do not describe
   an archive restore as this procedure.

### Never rewrite immutable stamper state

Never `DELETE`, `UPDATE`, `REPLACE`, or copy back any of:

- `stamp_items` — the reservation log; each row is a burned slot.
- `stamp_floors` — the append-only per-batch floor epochs.
- `stamp_clock` — the persisted timestamp high-water mark.
- `stamp_batches.snapshot_seq` / `snapshot_ref` — the durable snapshot cursor.

Schema triggers enforce part of this even from direct SQL, but only part:

- `stamp_items` and `stamp_floors` are fully immutable
  (`stamp_items_no_update`/`_no_delete`/`_no_replace_*`,
  `stamp_floors_no_update`/`_no_delete`/`_no_replace`/`_epoch_strict`).
- `stamp_clock` may only strictly increase and is never deleted or replaced
  (`stamp_clock_no_update`/`_no_delete`/`_no_replace`).
- `stamp_batches` parameters are frozen (`stamp_batches_guard_params`/
  `_no_replace`) and `expires_at` may only move later or from NULL to a value
  (`stamp_batches_expires_at_forward`).
- The snapshot cursor may only move **forward**:
  `stamp_batches_snapshot_seq_forward` rejects a **decrease** of
  `snapshot_seq`, but it deliberately **permits** the application's forward
  update. `snapshot_ref` has no trigger at all. Both fields are written by the
  application snapshotter; their integrity comes from application
  reconciliation plus the fail-closed startup head check above, **not** from
  the database.

The "never modify manually" rule therefore still applies to every field above
even where a trigger would not stop you. To "roll back", do not clear rows:
restore the whole database from a verified archive and let startup recover, or
restore the gateway-side feed/snapshot state. `restore.sh` installs the archive
verbatim and only ever opens the restored databases read-only for its readiness
checks, so it never destructively clears stamper state.

### Wall clock at or beyond the last issuer time

- The restore host's wall clock is an **operator-enforced prerequisite**, not
  something startup can verify. `Service.RaiseClockFloor` only ever **raises**
  the durable `stamp_clock` floor to `max(existing high-water, current wall
  clock)` before prewarm and before any listener serves. It **returns success
  when the persisted high-water is already ahead** of the host clock, and it
  cannot tell that a restored database predates timestamps issued after its
  backup — such a database simply has no record of them. A clock gap across an
  older restore is therefore **undetectable at startup**; only the operator
  prevents it. Confirm the host clock is at or beyond the last issuer time
  before starting a restore.

### Confirm migrations 19 and 20 before enabling writes

Before enabling push/write traffic on a restored or upgraded database, confirm
the stamper schema is migrated:

```bash
sqlite3 /srv/uncloud-registry-restored/controlplane.db \
  "select max(version) from schema_migrations;"                 # expect >= 20
sqlite3 /srv/uncloud-registry-restored/controlplane.db \
  "select name from sqlite_master where type='table' and name in ('stamp_floors','stamp_clock');"
sqlite3 /srv/uncloud-registry-restored/controlplane.db \
  "select name from sqlite_master where type='trigger' and name like 'stamp_%';"
```

Migrations 19 (`stamp_floors`) and 20 (`stamp_clock`) are applied
automatically by the control plane at startup; these reads confirm them before
traffic. A startup that cannot migrate exits before serving.

### Exactly one process/container per control-plane database

- Exactly **one** process/container may mount or use a control-plane database.
  `OpenSQLite` canonicalizes the database target (percent-decodes `file:` URIs
  and resolves symlinks), opens SQLite on that **same** resolved target, and
  takes a nonblocking process-lifetime `flock` on a lock sidecar. The sidecar
  name is derived from the database file's **stable identity** (device:inode)
  and lives in a **shared lock-root directory** — never a process-private temp
  path, so containers that share the database volume still contend. By default
  the lock root is the canonical database's own directory, which unifies
  symlink, percent-encoded, and same-directory hard-link aliases. When the
  database can be reached through hard-link aliases in **different** directories
  (for example several containers sharing one volume), set
  `CONTROLPLANE_DB_LOCK_ROOT` to a writable directory **on the same filesystem
  that every opener is given identically** (commonly the shared volume's mount
  point, or a directory on it). Because the sidecar name is identity-based, one
  shared root makes cross-directory aliases contend; a configured root is never
  silently downgraded — a missing or invalid root fails startup closed. A
  database file with more than one hard link at acquisition (`nlink != 1`) is
  refused fail-closed rather than locked. A second live process fails closed at
  startup with a fixed, data-free error before any migration or stamper work.
  The lock is released on `Store.Close`. `restore.sh`'s `lsof` guard is a
  courtesy pre-check; the runtime lock is the enforcement backstop, so a
  misconfigured second replica cannot corrupt stamper state.

### Predeployment readiness checklist (read-only)

Run all of these against the restored tree **before** starting traffic:

```bash
# 1. archive is clean and its recorded schema matches the files
bash scripts/operations/verify-backup.sh --backup-dir <backup>

# 2. schema, integrity, and foreign keys on the restored database
sqlite3 /srv/uncloud-registry-restored/controlplane.db "pragma integrity_check;"
sqlite3 /srv/uncloud-registry-restored/controlplane.db "pragma foreign_key_check;"
sqlite3 /srv/uncloud-registry-restored/controlplane.db \
  "select max(version) from schema_migrations;"                 # expect >= 20

# 3. after `docker compose up -d`, both services report ready
curl -fsS http://127.0.0.1:<controlplane-port>/readyz
curl -fsS http://127.0.0.1:<registry-port>/readyz
```

Startup itself refuses detectable local/remote head drift, so a stale or
foreign snapshot head stops the process instead of being overwritten.

### Before the first real push (Phase 2.6a, approval-gated)

Before the first real push path ships, rerun the Phase 2.6a measurement on
pop-os. That step is **read-only** but is separately approval-gated and must
not be run as part of a routine deploy.