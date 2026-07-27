# DistCp transfer path

**File:** `core/DistCpTransferRunner.scala`  
**Validation:** `Validation.distCp` in `core/Validation.scala`

## Intuition

For raw HDFS trees that should be copied byte-for-byte (not Hive ACID table dirs), shell out to the cluster’s `hadoop distcp`, then compare file counts and total bytes before publishing.

## Why a separate runner

- No logical schema — DistCp is a filesystem copy.
- Creating a Spark session would be wasted cost and a false dependency.
- Validation switches from rows/schema to files/bytes.

## Microworld

```text
Input:  source.path=hdfs://ns/data/events/..., basePath=abfss://.../raw/events/..., runId R2
Step 1: ensure staging/snapshot/commit for R2 absent
Step 2: ProcessBuilder:
          hadoop distcp [-m N] [extra args...] <source.path> <stagingPath>
Step 3: waitFor(); require exit code 0
Step 4: ContentSummary(source) and ContentSummary(staging)
Step 5: Validation.distCp(file counts + byte lengths)
Step 6: write manifest (outputFormat = "original")
Step 7: require valid → rename staging → snapshot → write commit
```

Command construction:

```text
Seq(hadoopCommand, "distcp")
  ++ optional (-m, mappers)
  ++ distcp.arguments
  ++ Seq(source.path, stagingPath)
```

`inheritIO()` streams DistCp logs to the job driver stdout/stderr.

## Validation — `Validation.distCp`

If `validation.count` is true:

- `sourceFiles == targetFiles`
- `sourceBytes == targetBytes`

`validation.schema` is irrelevant here (configs typically set it false).

## Important constraints

- Do **not** DistCp underlying directories of Hive ACID tables — export those via the Spark/table path.
- Staging and snapshot still must be on the same FS URI for rename publish.
- PlatformCompatibility is **not** invoked on this path today.

## Next

[io-and-publication.md](io-and-publication.md) — shared publication mechanics.
