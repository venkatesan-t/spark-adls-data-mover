# C4 Level 3 — Components

## Codebase map

| Package / area | Key types | Role |
|---|---|---|
| root | `TransferApplication` | CLI entry, runId, Spark vs DistCp branch |
| `config` | `TransferConfig`, `SourceKind`, `*Config` | Load/validate Java properties |
| `core` | `SparkTransferRunner`, `DistCpTransferRunner` | Orchestrate transfer lifecycle |
| `core` | `SourceReader`, `Validation`, `PlatformCompatibility` | Read, check, runtime guard |
| `io` | `PathLayout`, `HadoopIo` | Paths, FS ops, publish, commit |
| `model` | `TransferManifest`, `TransferResult`, `Hashing`, `Json` | Domain records + tiny JSON |
| `conf/` | `*.properties` | Example transfer configs |
| `deploy/` | submit script, job JSON | How platforms invoke the JAR |
| `src/test` | `*Spec` | Unit tests for config, validation, paths, models |

## Component diagram

```mermaid
C4Component
  title ADLS Transfer JAR — Components

  Container_Boundary(jar, "ADLS Transfer JAR") {
    Component(app, "TransferApplication", "Scala object", "Parses --config, creates runId, chooses runner")
    Component(config, "TransferConfig", "config package", "Loads and validates properties into typed config")
    Component(compat, "PlatformCompatibility", "core", "Rejects unsupported Java/Scala/Spark combinations")
    Component(sparkRunner, "SparkTransferRunner", "core", "Read → write staging → validate → publish → commit")
    Component(distcpRunner, "DistCpTransferRunner", "core", "DistCp → summarize → validate → publish → commit")
    Component(reader, "SourceReader", "core", "table / files / delta-cdf DataFrame reads")
    Component(validation, "Validation", "core", "Row/schema or file/byte checks")
    Component(io, "HadoopIo + PathLayout", "io", "FS ensureAbsent, rename publish, manifest, commit")
    Component(model, "TransferModels", "model", "Manifest, result, hashing, minimal JSON")
  }

  Component_Ext(spark, "SparkSession / Spark SQL", "Cluster-provided")
  Component_Ext(hadoop, "Hadoop FileSystem / DistCp", "Cluster-provided")
  Component_Ext(props, "transfer.properties", "Config store")

  Rel(app, config, "load(path)")
  Rel(app, compat, "validate(spark) on Spark path")
  Rel(app, sparkRunner, "run when not distcp")
  Rel(app, distcpRunner, "run when kind=distcp")
  Rel(sparkRunner, reader, "read source")
  Rel(sparkRunner, validation, "spark checks")
  Rel(sparkRunner, io, "stage / publish / commit")
  Rel(distcpRunner, validation, "distcp checks")
  Rel(distcpRunner, io, "stage / publish / commit")
  Rel(sparkRunner, model, "build manifest/result")
  Rel(distcpRunner, model, "build manifest/result")
  Rel(config, props, "reads")
  Rel(sparkRunner, spark, "DataFrame read/write")
  Rel(distcpRunner, hadoop, "ProcessBuilder distcp + ContentSummary")
  Rel(io, hadoop, "Path rename / create")
```

## Pipeline (shared by both runners)

```text
ensureAbsent(staging, snapshot, commit)
        |
        v
   copy/write into staging
        |
        v
   validate (fail => no publish)
        |
        v
   write manifest into staging
        |
        v
   rename staging -> snapshot   (atomic publish)
        |
        v
   write commit properties under _control
```

## Ownership boundaries

| Concern | Owner | Must not |
|---|---|---|
| CLI / runId / runner choice | `TransferApplication` | Know FS path details |
| Property parsing rules | `TransferConfig` | Talk to Spark/Hadoop |
| DataFrame construction | `SourceReader` | Publish or validate |
| Pass/fail rules | `Validation` | Touch filesystem |
| Path shape | `PathLayout` | Perform I/O |
| FS mutations | `HadoopIo` | Know Spark SQL |
| Orchestration | `*TransferRunner` | Embed platform secrets |

## Source-kind routing

| `source.kind` | Runner | Reader |
|---|---|---|
| `table` | Spark | `spark.table` (+ optional `versionAsOf`) |
| `files` | Spark | `spark.read.format(...).load(path)` |
| `delta-cdf` | Spark | Delta `readChangeFeed` + version bounds |
| `distcp` | DistCp | No DataFrame; `hadoop distcp` process |

## Next

[04-code/](../04-code/README.md) — detailed code walkthroughs.
