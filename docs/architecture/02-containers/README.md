# C4 Level 2 — Containers

## Deployment mental model

One **thin JAR** runs in two runtime shapes:

```text
                 adls-transfer-app thin JAR
                 main: TransferApplication
                           |
           +---------------+---------------+
           |                               |
           v                               v
  Spark path (table/files/CDF)    DistCp path (kind=distcp)
  SparkSession + SQL              hadoop distcp process
  PlatformCompatibility check     no Spark session
           |                               |
           +---------------+---------------+
                           v
              Hadoop FileSystem (ABFS / HDFS / local)
              staging → validate → rename → commit
```

## Container diagram

```mermaid
C4Container
  title ADLS Transfer Application — Containers

  Person(operator, "Platform Engineer")

  System_Boundary(control, "Control plane (external)") {
    Container(scheduler, "Scheduler", "Workflows / Airflow / ADF", "Triggers runs with --config path")
    Container(configStore, "Config store", "Volumes / HDFS / NFS", "Java .properties files")
  }

  System_Boundary(dataplane, "Data plane (this repo)") {
    Container(jar, "ADLS Transfer JAR", "Scala 2.12 / Spark 3 APIs", "Reads source, stages, validates, publishes, commits")
    ContainerDb(confExamples, "Example configs", "conf/*.properties", "Templates for Databricks, CDP, DistCp, local smoke")
    Container(deployHelpers, "Deploy helpers", "deploy/", "spark-submit script and Databricks job JSON")
  }

  System_Boundary(platforms, "Execution platforms") {
    Container(dbxRuntime, "Databricks Runtime", "Spark 3.3-3.5 / Scala 2.12", "Supplies Spark, Delta, ABFS via UC")
    Container(cdpRuntime, "CDP Spark / YARN", "Spark 3.3 / Java 8+", "Supplies Spark, Hive, Hadoop, DistCp, ABFS")
  }

  System_Ext(sources, "Source data", "Delta / Hive / files / HDFS")
  System_Ext(adls, "ADLS Gen2 landing", "abfss://...")

  Rel(operator, configStore, "Authors transfer properties")
  Rel(scheduler, jar, "Invokes main with --config")
  Rel(jar, configStore, "Reads properties at start")
  Rel(jar, dbxRuntime, "Runs as JAR task on Databricks")
  Rel(jar, cdpRuntime, "Runs via spark-submit on YARN")
  Rel(jar, sources, "Reads tables / paths")
  Rel(jar, adls, "Writes _staging, snapshots, _control")
```

## Container responsibilities

### ADLS Transfer JAR (`src/main/scala`)

- CLI: `--config <path>` only
- Load properties → `TransferConfig`
- Branch:
  - `source.kind=distcp` → `DistCpTransferRunner` + Hadoop `Configuration`
  - else → `SparkSession` → `PlatformCompatibility.validate` → `SparkTransferRunner`
- Print `TransferResult.toJson` on success

### Example configs (`conf/`)

| File | Intent |
|---|---|
| `databricks-full.properties` | Full Databricks table snapshot |
| `databricks-cdf.properties` | Delta CDF incremental export |
| `cdp-hive.properties` | Hive table export with filter |
| `cdp-distcp.properties` | Physical HDFS → ADLS DistCp |
| `local-smoke.properties` | Local files + `spark.master=local[2]` |

> **Working-tree note:** `conf/databricks-full.properties` is currently corrupted (`file` reports `data`). Restore with `git show HEAD:conf/databricks-full.properties` or rebuild from README. Other `conf/` files are intact.

### Deploy helpers (`deploy/`)

- `cdp-submit.sh` — YARN cluster `spark-submit`
- `databricks-job.example.json` — JAR task skeleton

### Build (`build.sbt`)

- Default `spark.scope=provided` → thin production JAR
- `-Dspark.scope=compile` only for local `run`
- Versions via `-Dspark.version` / `-Dscala.version`

## ADLS path layout (container data store)

```text
destination.basePath
├── _staging/<runId>                         private / incomplete
├── snapshots/<runId>/                       published immutable data
│   └── _transfer_manifest.json
└── _control/<safe-transfer-id>/commits/
    └── <runId>.properties                   commit pointer
```

Boundary rules:

- Staging and snapshot must share the **same filesystem URI**
- Existing staging / snapshot / commit paths are never overwritten
- No Azure storage secrets in this repo

## Next

[03-components/](../03-components/README.md) — internal packages and pipeline.
