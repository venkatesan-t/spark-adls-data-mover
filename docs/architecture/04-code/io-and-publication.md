# I/O and publication — `PathLayout` + `HadoopIo`

**File:** `src/main/scala/com/example/adlstransfer/io/HadoopIo.scala`

## PathLayout

Given `basePath`, `transferId`, `runId`:

| Field | Path |
|---|---|
| `stagingPath` | `<base>/_staging/<runId>` |
| `snapshotPath` | `<base>/snapshots/<runId>` |
| `manifestPathInStaging` | `<staging>/_transfer_manifest.json` |
| `manifestPathInSnapshot` | `<snapshot>/_transfer_manifest.json` (after rename) |
| `commitPath` | `<base>/_control/<safe(transferId)>/commits/<runId>.properties` |

`safe(transferId)` replaces non `[A-Za-z0-9._-]` characters with `_` so IDs like `sales/orders` become `sales_orders` in the control tree.

## HadoopIo operations

| Method | Behavior |
|---|---|
| `ensureAbsent` | Fail if path exists — no overwrite |
| `writeUtf8` | Create parent dirs; write UTF-8; optional overwrite flag |
| `writeManifest` | JSON + newline, `overwrite=false` |
| `publishDirectory` | Same FS URI required; mkdir parent; `rename(staging, snapshot)` |
| `writeCommit` | Immutable properties file (`create(..., false)`) |
| `deleteNewStaging` | Recursive delete on failure when `keepFailedStaging=false` |
| `contentSummary` | DistCp file/byte metrics |

## Atomic publish contract

```text
require same FileSystem URI for staging and snapshot
require staging exists
require snapshot does not exist
mkdirs(snapshot parent)
require rename(staging → snapshot) succeeded
```

Rename is the publication barrier. Until it succeeds, consumers should see nothing under `snapshots/<runId>`.

## Commit record fields

Written after successful publish:

- `transfer.id`, `run.id`
- `source.platform`, `source.kind`, `source.location`
- optional `source.versionAsOf` / `startingVersion` / `endingVersion`
- `destination.snapshotPath`, `destination.manifestPath`
- `published.at`, `validation.passed`

Consumers should discover snapshots through these commits, not by scanning `_staging`.

## Models involved

**File:** `model/TransferModels.scala`

- `TransferManifest` — richer JSON for the sidecar in the snapshot
- `TransferResult` — shorter JSON printed to stdout for the scheduler
- `Hashing.sha256` — schema fingerprint for Spark validation
- `Json` — tiny hand-rolled encoder (no extra JSON library on the thin JAR)

## Next

[05-behavior/](../05-behavior/README.md) — scenarios, invariants, and self-test.
