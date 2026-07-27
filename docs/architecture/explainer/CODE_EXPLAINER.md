# Code Explainer — ADLS Transfer Application

Linear teaching walkthrough of the **whole codebase**, following the code-explainer skill structure (background → problem → intuition → mental model → map → walkthrough → behavior → invariants → self-test → reading path).

For C4 diagrams split by level, see the sibling folders under [`../`](../README.md).

---

## 1. Background

This repository is a **Scala / SBT thin-JAR Spark worker** that publishes datasets to **ADLS Gen2 (ABFS)**. It is the data-plane half of a transfer architecture: schedulers invoke it; it does not schedule itself.

### Important modules

| Area | Path | What it does |
|---|---|---|
| Entry | `TransferApplication.scala` | CLI (`--config`), `runId`, Spark vs DistCp branch |
| Config | `config/TransferConfig.scala` | Load/validate Java properties into typed config |
| Core | `core/*TransferRunner.scala` | Orchestrate stage → validate → publish → commit |
| Core | `core/SourceReader.scala` | Build Spark DataFrames (`table` / `files` / `delta-cdf`) |
| Core | `core/Validation.scala` | Row/schema or file/byte checks |
| Core | `core/PlatformCompatibility.scala` | Reject unsupported Java/Scala/Spark (Spark path) |
| I/O | `io/HadoopIo.scala`, `PathLayout` | Paths, FS ops, atomic rename, manifests, commits |
| Model | `model/TransferModels.scala` | Manifest, result, SHA-256, minimal JSON |
| Examples | `conf/*.properties`, `deploy/*` | How to configure and submit jobs |
| Tests | `src/test/scala/**` | Config, validation, paths, models, compatibility |

### Data / control flow (high level)

```text
Scheduler
   |  --config path
   v
TransferApplication
   |-- DistCp runner  --> hadoop distcp --> staging
   `-- Spark runner   --> SourceReader --> write staging
                              |
                              v
                    Validation --> (fail: no publish)
                              |
                              v
              rename staging -> snapshots
                              |
                              v
              write _control/.../commits/<runId>.properties
```

### Domain concepts

- **`transfer.id`** — stable logical name of a transfer definition.
- **`runId`** — unique execution id (`yyyyMMdd'T'HHmmssSSS'Z'-` + 8 hex chars).
- **Staging** — private write area: `<base>/_staging/<runId>`.
- **Snapshot** — published immutable area: `<base>/snapshots/<runId>`.
- **Manifest** — `_transfer_manifest.json` inside the snapshot.
- **Commit** — immutable pointer under `<base>/_control/<safe-id>/commits/`.
- **Source kind** — `table` | `files` | `delta-cdf` | `distcp`.

### Prerequisite abstractions

- Cluster supplies Spark, Hadoop, ABFS, and (when needed) Delta — the JAR is thin (`provided` scope).
- Auth lives outside the JAR (Unity Catalog / managed identity / Entra OAuth).
- Compatibility baseline: Scala 2.12, Spark 3.3–3.5, Java 8+ bytecode (see `docs/COMPATIBILITY_PLAN.md`).

---

## 2. Problem Being Solved

**Problem:** Teams need a repeatable, auditable way to land Databricks / CDP data into a shared ADLS zone without consumers reading half-written directories, without baking secrets into jobs, and without maintaining divergent copy scripts per platform.

**Why ad-hoc approaches are insufficient:**

- Notebooks often overwrite destination paths in place.
- Consumers race writers when there is no staging/publish barrier.
- CDP DistCp and Databricks Spark exports diverge in validation and layout.
- Secrets and identity drift into application code.

**What this codebase is:** an architectural **feature enablement** of a reusable data-plane worker — not a one-off bugfix. It standardizes:

```text
configure → read → stage → validate → atomic publish → immutable commit
```

---

## 3. Intuition Before Details

Treat every run like a **git commit**, not like editing files in place.

1. All writes go to a private staging directory named by `runId`.
2. Cheap consistency checks must pass (rows/schema for Spark; files/bytes for DistCp).
3. Staging is **renamed** to `snapshots/<runId>` on the same filesystem — that rename is the publish barrier.
4. A small commit file under `_control` tells consumers which snapshot is safe to read.

If validation fails, nothing is published. Staging may be kept for diagnosis (`publish.keepFailedStaging=true` by default).

DistCp is the same lifecycle with a different copy engine: shell out to `hadoop distcp` instead of Spark DataFrames.

---

## 4. Key Mental Model

### Module boundaries

```text
TransferApplication     owns CLI, runId, runner choice
TransferConfig          owns property parsing and source-kind rules
*TransferRunner         owns lifecycle orchestration
SourceReader            owns DataFrame construction only
Validation              owns pass/fail rules only (no FS)
PathLayout              owns path shape only (no I/O)
HadoopIo                owns filesystem mutations
TransferModels          owns records + JSON/hash helpers
```

### Lifecycle of one run

```text
[configured]
     |
     v
[paths reserved]  ensureAbsent(staging, snapshot, commit)
     |
     v
[staged]          data present under _staging/<runId>
     |
     v
[validated]       ValidationResult.valid == true  (else abort)
     |
     v
[manifested]      _transfer_manifest.json in staging
     |
     v
[published]       rename -> snapshots/<runId>
     |
     v
[committed]       _control/.../commits/<runId>.properties
```

### Ownership of data

- **Source systems** own the authoritative source tables/paths.
- **This worker** owns staging, snapshot, manifest, and commit objects under `destination.basePath`.
- **Consumers** own how they discover commits and read snapshots; they must not read `_staging`.

### Sync vs async

- A single JVM process runs synchronously to completion (or failure).
- Spark jobs inside that process are distributed; DistCp is a child process with `waitFor()`.
- There is no internal queue or long-running daemon.

### What must always remain true

1. No commit without a successful snapshot rename after validation.
2. No overwrite of existing staging / snapshot / commit for a `runId`.
3. Staging and snapshot share the same filesystem URI.
4. Secrets are not in this JAR.

---

## 5. Change Map (codebase map)

Adapted for a whole-repo explanation — “what exists and why,” not a git diff.

| Area | What is here | Why it matters |
|---|---|---|
| `TransferApplication.scala` | Entry + DistCp/Spark branch | One main class for all platforms |
| `config/TransferConfig.scala` | Typed properties + kind rules | Fail bad configs before any I/O |
| `core/SparkTransferRunner.scala` | Logical export pipeline | Default path for tables/files/CDF |
| `core/DistCpTransferRunner.scala` | Physical copy pipeline | Raw HDFS trees without SQL |
| `core/SourceReader.scala` | Source adapters | Keeps runners free of read details |
| `core/Validation.scala` | Spark + DistCp checks | Publication gate |
| `core/PlatformCompatibility.scala` | Runtime contract guard | Clear failure on Spark 4 / Scala 2.13 |
| `io/HadoopIo.scala` | Publish/commit FS ops | Atomic rename + immutable commits |
| `model/TransferModels.scala` | Manifest/result/JSON | No extra JSON library on thin JAR |
| `conf/*.properties` | Example transfers | Copy-and-edit starting points |
| `deploy/*` | submit / job JSON | Documents invocation shape |
| `src/test/scala/**` | Unit specs | Config edge cases, validation, paths |
| `build.sbt` | Thin JAR, Java 8 bytecode | CDP + Databricks Spark 3 sharing |

**Not in this repo (by design):** scheduler, secret store, catalog, retention cleaner, alerting.

**Working-tree note:** `conf/databricks-full.properties` is currently corrupted binary data after the header lines; restore from git before using.

---

## 6. Detailed Code Walkthrough

### 6.1 Entry point — `TransferApplication`

1. Accepts only `--config <path>`; anything else throws usage error.
2. Loads `TransferConfig`.
3. Builds `runId` once (timestamp + short UUID).
4. If `source.kind == distcp` → `DistCpTransferRunner(new Configuration)`.
5. Else → build `SparkSession`, `PlatformCompatibility.validate(spark)`, `SparkTransferRunner(spark).run`, then `spark.stop()`.
6. Prints `TransferResult.toJson` to stdout for the scheduler to capture.

**Why:** DistCp should not pay for a Spark session; Spark path must fail fast on unsupported runtimes before reading data.

### 6.2 Config — `TransferConfig`

- Parses Java `.properties` (no Typesafe Config / HOCON dependency).
- Prefix maps: `source.options.*`, `destination.options.*`, `spark.config.*`.
- Enforces kind-specific required fields (`table`, `path`, `startingVersion`, etc.).
- Strips trailing `/` from `destination.basePath`; rejects empty/root-like values.

**Why:** Same config format works on Databricks Volumes, HDFS, or local disk without adding libraries to the thin JAR.

### 6.3 Core logic — Spark path

`SourceReader.read`:

- `table` → optional `versionAsOf`, then `spark.table`
- `files` → `format` + options + `load(path)`
- `delta-cdf` → Delta `readChangeFeed` with version bounds
- optional `source.filter` → `where`

`SparkTransferRunner.run`:

1. `ensureAbsent` staging/snapshot/commit
2. Read source; hash schema; optional `count()`
3. Write staging (`errorifexists`, compression, partitions, options)
4. Re-read staging; compute target metrics
5. `Validation.spark`
6. Write manifest into staging
7. `require(valid)` then `publishDirectory` then `writeCommit`
8. On failure, optionally `deleteNewStaging`

**Why write then re-read:** validation compares what was actually persisted, not only the in-memory DataFrame.

### 6.4 Core logic — DistCp path

`DistCpTransferRunner.run`:

1. Same path reservation
2. `ProcessBuilder(hadoop, distcp, [-m N], extraArgs..., source, staging).inheritIO().waitFor()`
3. `ContentSummary` on source and staging
4. `Validation.distCp` (files + bytes when count validation on)
5. Manifest (`outputFormat = "original"`) → publish → commit

**Why separate runner:** physical copy has no Spark schema; validation and metrics differ.

### 6.5 Helpers

- **`Validation`** — pure functions returning `ValidationResult(valid, messages)`.
- **`PlatformCompatibility`** — Java ≥ 8, Scala 2.12.x, Spark 3.3–3.5.
- **`Hashing.sha256`** — fingerprints `schema.json`.
- **`Json`** — minimal encoder for manifests/results.

### 6.6 Integration points — `HadoopIo` / `PathLayout`

```text
base/_staging/<runId>
base/snapshots/<runId>/_transfer_manifest.json
base/_control/<safe(transferId)>/commits/<runId>.properties
```

`publishDirectory` requires same FS URI, staging exists, snapshot absent, then `rename`.

`writeCommit` stores transfer id, run id, source coords, snapshot/manifest paths, `published.at`, `validation.passed`.

### 6.7 Tests

| Spec | Confirms |
|---|---|
| `TransferConfigSpec` | Prefixed options, CDF required versions, ending ≥ starting |
| `ValidationSpec` | Spark match/mismatch; DistCp file/byte checks |
| `PathLayoutSpec` | Staging/snapshot/manifest/commit path shapes + id sanitization |
| `PlatformCompatibilitySpec` | Supported/unsupported runtime combos |
| `TransferModelsSpec` | Manifest/result JSON / hashing behavior |

---

## 7. Behavior Walkthrough

### Happy path — Spark table

```text
Input:  source.kind=table, validation.count=true, validation.schema=true
Process:
  read → stage → counts/schemas match → manifest → rename → commit
Output:
  snapshots/<runId> + commit properties + stdout validationPassed=true
```

### Happy path — DistCp

```text
Input:  source.kind=distcp, validation.count=true
Process:
  hadoop distcp → file/byte summaries match → manifest → rename → commit
Output:
  snapshot with original files; manifest outputFormat=original
```

### Validation failure

```text
Input:  source rows != target rows (or DistCp bytes differ)
Process:
  staging written; manifest may exist in staging; require(valid) throws
Output:
  no snapshot, no commit
  staging retained by default (keepFailedStaging=true)
```

### Path collision

```text
Input:  runId whose staging/snapshot/commit already exists
Process: ensureAbsent fails immediately
Output: no transfer work performed
```

### Unsupported cluster (Spark path)

```text
Input:  Spark 4 / Scala 2.13 runtime with this Scala 2.12 JAR
Process: PlatformCompatibility.validate fails before SourceReader
Output: fail-fast error; no ADLS writes
```

### Compared to “write in place” (conceptual before)

```text
Before (ad-hoc): writer writes directly to final path; consumers may see partial data
After  (this app): writers only publish via rename after validation; commits point to safe snapshots
```

---

## 8. Risks, Edge Cases, and Invariants

### Invariants

- This is safe because incomplete data stays under `_staging` until rename succeeds.
- A commit file implies validation passed and snapshot publish completed.
- Existing staging/snapshot/commit paths are never overwritten.

### Assumptions

- This assumes the cluster provides Spark/Hadoop/ABFS/Delta capabilities matching the job.
- This assumes DistCp’s `hadoop` command is on the driver PATH for DistCp jobs.
- This assumes directory rename within one FS URI is an adequate publish barrier for the landing store.
- This assumes SHA-256 of Spark `schema.json` is a sufficient MVP schema check.

### Edge cases handled

- Missing required properties / invalid kind / bad CDF version order → fail at config load.
- Unsupported Spark/Scala on Spark path → fail at compatibility check.
- Validation mismatch → no publish.
- Failed staging cleanup optional via `publish.keepFailedStaging`.

### Edge cases still not handled here

- Scheduler retries, deduplication across overlapping runs, alerting.
- Retention of old snapshots/commits.
- Deep data reconciliation beyond counts/schema or files/bytes.
- Misconfigured DistCp of Hive ACID underlying dirs (operational foot-gun; documented in README).
- DistCp path does **not** call `PlatformCompatibility` today.
- Working-tree corruption of `conf/databricks-full.properties`.

### Performance

- Spark `validation.count=true` fully scans source and destination — expensive at scale.
- A future refactor may want sampling, partition-level checks, or external reconciliation hooks.
- Tune `destination.maxRecordsPerFile` and DistCp `-m` for file sizes / parallelism.

### Hidden coupling

- Hand-rolled JSON field names are a consumer contract.
- `PathLayout.safe` changes filesystem folder names for ids containing `/` or other unsafe chars.
- Opaque `*.options.*` maps are passed straight to Spark — typos surface only at runtime.

### Compatibility

- One Scala 2.12 artifact for CDP Spark 3.3 and Databricks Spark 3.3–3.5.
- This breaks if you deploy the same JAR onto Spark 4 / Scala 2.13 — build a separate artifact instead.

---

## 9. Self-Test

1. Why does publication rename `_staging` → `snapshots` instead of writing directly into `snapshots`?
2. Which type owns path *shape*, and which type owns path *mutation*? What goes wrong if those blur?
3. Why does `source.kind=distcp` skip `SparkSession` creation?
4. What invariant forces staging and snapshot onto the same filesystem URI?
5. If validation fails after the manifest is written into staging, is a commit created? Why?
6. Why is `PlatformCompatibility` placed after `SparkSession` creation but before `SparkTransferRunner.run`?
7. What exactly does Spark “schema validation” compare?
8. With `publish.keepFailedStaging=false`, what happens to staging on failure?
9. Why should consumers follow `_control/.../commits` rather than only listing `snapshots/`?
10. Which source kind requires `source.startingVersion`, and what happens if `endingVersion < startingVersion`?

### Answer key

1. Rename is the atomic publish barrier so consumers never see partial data under the published prefix.  
2. `PathLayout` shapes paths; `HadoopIo` mutates FS. Blurring them mixes policy with I/O and makes testing/reuse harder.  
3. DistCp is a process-level filesystem copy; no DataFrame/SQL is required.  
4. Hadoop `rename` only works within one filesystem; `publishDirectory` enforces equal URIs.  
5. No — commit is written only after successful validation and rename.  
6. Needs `spark.version` from the session, but must block before any data-plane work.  
7. SHA-256 hashes of source vs re-read target `schema.json`.  
8. `HadoopIo.deleteNewStaging` recursively deletes the staging path.  
9. Commits are the immutable “validated + published” pointer; listing snapshots alone does not prove a run finished cleanly.  
10. `delta-cdf`; `TransferConfig` throws `IllegalArgumentException` at load time.

---

## 10. Suggested Reading Path

1. This file (full mental model).
2. `TransferApplication.scala` — entry and branch.
3. `config/TransferConfig.scala` — contract of a transfer.
4. `io/HadoopIo.scala` + `PathLayout` — publication contract.
5. `core/SparkTransferRunner.scala` — main happy path.
6. `core/SourceReader.scala` + `core/Validation.scala`.
7. `core/DistCpTransferRunner.scala` — physical copy path.
8. `core/PlatformCompatibility.scala` — runtime guard.
9. `model/TransferModels.scala` — manifest/result shape.
10. Tests under `src/test/scala` — confirm expected failures.
11. C4 folders if you want diagrams: [`01-context`](../01-context/README.md) → [`05-behavior`](../05-behavior/README.md).
12. [`../../COMPATIBILITY_PLAN.md`](../../COMPATIBILITY_PLAN.md) for the artifact matrix.
