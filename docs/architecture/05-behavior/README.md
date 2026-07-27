# Behavior, invariants, and self-test

## Behavior walkthroughs

### Happy path — Spark table export

```text
Input:  source.kind=table, validation.count+schema=true
Process:
  read table → write staging → counts/schemas match → manifest → rename → commit
Output:
  snapshots/<runId> exists
  _control/.../commits/<runId>.properties points at it
  stdout JSON with validationPassed=true
```

### Happy path — DistCp

```text
Input:  source.kind=distcp, validation.count=true
Process:
  hadoop distcp → file/byte summaries match → manifest → rename → commit
Output:
  snapshot with original files; manifest outputFormat=original
```

### Invalid / failed validation

```text
Input:  row counts differ (or DistCp bytes differ)
Before publish: staging may exist; manifest may already be in staging
After: exception thrown; no snapshot rename; no commit
       staging kept if publish.keepFailedStaging=true (default)
```

### Path collision

```text
Input:  reusing a runId that already has staging/snapshot/commit
Process: ensureAbsent fails immediately
Output: no data written for this attempt
```

### Unsupported runtime (Spark path)

```text
Input:  Spark 4 / Scala 2.13 cluster with this Scala 2.12 JAR
Process: PlatformCompatibility.validate fails before read/write
Output: clear IllegalArgumentException / require message
```

### Auth / identity failure

```text
Input:  ABFS credentials missing on cluster
Process: Hadoop FS create/rename fails during write or publish
Output: job fails; worker does not invent credentials
```

## Risks, edge cases, and invariants

### Invariants that must stay true

1. Consumers never read `_staging`.
2. A commit exists only after a successful snapshot rename.
3. Staging, snapshot, and commit paths for a `runId` are created at most once (no overwrite).
4. Staging and snapshot share the same filesystem URI.
5. Thin JAR carries no Azure storage secrets.
6. Spark 3 / Scala 2.12 artifact rejects Spark 4 / Scala 2.13 at startup (Spark path).

### Assumptions

- Cluster supplies Spark, Hadoop, ABFS, and (when needed) Delta.
- DistCp binary/`hadoop` command is on the driver PATH for DistCp jobs.
- Rename is atomic enough for the landing filesystem (true for HDFS/ABFS directory rename within one FS).
- Schema hash equality is a sufficient MVP schema check for Spark outputs.

### Edge cases still not fully owned by this worker

- Scheduler orchestration, retries, and alerting
- Retention cleanup of old snapshots/commits
- Domain-specific reconciliation beyond counts/schema or files/bytes
- Hive ACID safety if someone misconfigures DistCp on ACID dirs
- DistCp path does not run `PlatformCompatibility`
- Corrupted local example config: `conf/databricks-full.properties` in the working tree

### Performance notes

- `validation.count=true` on Spark path scans source and destination fully.
- Large routine incrementals may disable count validation after cheaper external reconciliation exists.
- `destination.maxRecordsPerFile` and DistCp `-m` control output parallelism/file sizes.

### Hidden coupling

- Manifest/result JSON is hand-rolled — field renames need coordinated consumer updates.
- Commit `transfer.id` sanitization means filesystem folder name may differ from logical id.
- Source/destination options are opaque string maps passed through to Spark.

## Self-test

1. Why does publication use rename from `_staging` to `snapshots` instead of writing directly into `snapshots`?
2. Which module owns “refuse to overwrite existing paths,” and what breaks if that check is removed?
3. Why does `source.kind=distcp` skip `SparkSession` creation?
4. What invariant ties staging and snapshot to the same filesystem URI?
5. When is a commit file written relative to validation failure?
6. Why is `PlatformCompatibility` checked after Spark session creation but before `SparkTransferRunner.run`?
7. What does schema validation actually compare — rows, files, or something else?
8. If `publish.keepFailedStaging=false` and validation fails, what filesystem cleanup occurs?
9. Why should consumers key off `_control/.../commits` rather than listing `snapshots/` alone?
10. Which source kind requires `source.startingVersion`, and what happens if `endingVersion < startingVersion`?

### Answer key (brief)

1. So incomplete data is never visible under the published prefix; rename is the atomic barrier.  
2. `HadoopIo.ensureAbsent` (via runners); overwrites could destroy prior runs or race consumers.  
3. DistCp is a process-level FS copy; no DataFrame/SQL needed.  
4. `HadoopIo.publishDirectory` requires equal FS URIs so `rename` is valid.  
5. Never — commit is only after successful validation and rename.  
6. Fail unsupported clusters before any data plane work; needs `spark.version`.  
7. SHA-256 of Spark `schema.json` for source vs re-read target.  
8. `deleteNewStaging(stagingPath)` recursive delete.  
9. Commits are the immutable pointer that validation passed and publish finished.  
10. `delta-cdf`; config load throws `IllegalArgumentException`.

## Suggested reading path (recap)

1. [01-context](../01-context/README.md)  
2. [02-containers](../02-containers/README.md)  
3. [03-components](../03-components/README.md)  
4. [04-code/entry-point.md](../04-code/entry-point.md) → spark or distcp → io  
5. Tests under `src/test/scala`  
6. [`COMPATIBILITY_PLAN.md`](../../COMPATIBILITY_PLAN.md) for artifact matrix
