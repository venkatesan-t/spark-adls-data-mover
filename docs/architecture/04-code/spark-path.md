# Spark transfer path

**Files:**

- `core/SourceReader.scala`
- `core/SparkTransferRunner.scala`
- `core/Validation.scala` (`Validation.spark`)

## Intuition

Read a DataFrame from the source, write it into staging with `errorifexists`, re-read staging for metrics, validate, then publish + commit.

## 1. Source read — `SourceReader`

| Kind | Behavior |
|---|---|
| `table` | `spark.read` (+ optional `versionAsOf`) then `.table(name)` |
| `files` | `spark.read.format(format).options(...).load(path)` |
| `delta-cdf` | Delta format, `readChangeFeed=true`, `startingVersion`, optional `endingVersion`, then table or path |
| `distcp` | Throws — wrong runner |

Optional `source.filter` becomes `DataFrame.where(...)`.

`source.options.*` properties become reader options.

## 2. Orchestration — `SparkTransferRunner.run`

Microworld:

```text
Input:  config for table main.sales.orders, basePath abfss://.../orders, runId R1
Step 1: refuse if _staging/R1, snapshots/R1, or commit for R1 already exist
Step 2: SourceReader.read → DataFrame
Step 3: sourceSchema = sha256(schema.json); sourceRows = count() if validation.count
Step 4: write DataFrame to _staging/R1 (format/compression/partitionBy/options)
Step 5: re-read staging; targetSchema / targetRows
Step 6: Validation.spark(...)
Step 7: write _transfer_manifest.json into staging (overwrite=false)
Step 8: require(valid) — else throw, optionally delete staging
Step 9: rename _staging/R1 → snapshots/R1
Step 10: write commit properties under _control
Output: TransferResult with snapshot/manifest/commit paths
```

Write options:

- mode `errorifexists` (never silent overwrite)
- optional compression, `maxRecordsPerFile`, partition columns, destination options

## 3. Validation — `Validation.spark`

When enabled:

- row counts must match (`sourceRows == targetRows`)
- target rows must be ≥ `minimumRows`
- schema SHA-256 hashes must match

Validation failure means **no rename and no commit**.

## Design choices worth noticing

- Schema hash is over Spark `schema.json` — format-preserving enough for this MVP, not a full data equality check.
- Full row count scans both source and destination; expensive for huge tables (README already warns to disable for large routine incrementals).
- Manifest is written **before** the hard `require(valid)`, so a failed staging dir can still contain diagnostics if kept.

## Next

[io-and-publication.md](io-and-publication.md) for rename/commit details, or [distcp-path.md](distcp-path.md) for the non-Spark path.
