# Entry point — `TransferApplication`

**File:** `src/main/scala/com/example/adlstransfer/TransferApplication.scala`

## Role

Single process entry. It does four things and then exits:

1. Parse `--config <path>`
2. Load `TransferConfig`
3. Allocate a unique `runId`
4. Dispatch to DistCp or Spark runner and print JSON result

## Why this shape

- Schedulers only need one main class and one CLI flag.
- DistCp does not need a `SparkSession`, so the branch avoids creating one.
- `runId` is generated once at the edge so both runners share the same identity for paths and commits.

## Control flow

```text
main(args)
  configPath = parseConfigPath(args)     # only "--config path" accepted
  config     = TransferConfig.load(...)
  runId      = timestampZ + "-" + 8 uuid chars
  if config.source.kind == DistCp
      DistCpTransferRunner(new Configuration).run(config, runId)
  else
      SparkSession.builder...getOrCreate()
      PlatformCompatibility.validate(spark)
      SparkTransferRunner(spark).run(config, runId)
      spark.stop()
  println(result.toJson)
```

## Config contract (loaded next)

**File:** `config/TransferConfig.scala`

Important typed pieces:

- `SourceConfig` — platform, kind, table/path, format, filter, Delta versions, options
- `DestinationConfig` — basePath, format, compression, partitionBy, maxRecordsPerFile, options
- `ValidationConfig` — count/schema flags + minimumRows
- `PublishConfig` — keepFailedStaging
- `DistCpConfig` — hadoopCommand, mappers, arguments

Source validation highlights:

| Kind | Required |
|---|---|
| `table` | `source.table` |
| `files` | `source.path` |
| `delta-cdf` | table or path + `startingVersion`; `endingVersion >= startingVersion` if both set |
| `distcp` | `source.path` |

`destination.basePath` is required, non-empty, trailing `/` stripped.

## Platform guard (Spark path only)

**File:** `core/PlatformCompatibility.scala`

Fails fast unless:

- Java major ≥ 8
- Scala binary is 2.12.x
- Spark major is 3 and minor is 3–5

DistCp path currently **skips** this check because no Spark session is created.

## Next

- Logical transfers: [spark-path.md](spark-path.md)
- Physical copies: [distcp-path.md](distcp-path.md)
- Publication mechanics: [io-and-publication.md](io-and-publication.md)
