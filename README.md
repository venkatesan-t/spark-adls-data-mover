# ADLS Transfer Application

This is a Scala/SBT Spark application for publishing consistent datasets from:

- Azure Databricks tables to Azure Data Lake Storage Gen2 (ADLS Gen2)
- CDP Hive tables to ADLS Gen2
- CDP HDFS paths to ADLS Gen2 through Hadoop DistCp

The project implements the reusable **data-plane worker** from the architecture plan: configuration, source adapters, staging, validation, immutable manifests, atomic publication, and commit records. A scheduler such as Databricks Workflows, Airflow, ADF, Control-M, or an internal API can invoke the same JAR.

## How SBT and IntelliJ fit together

Codex created the project and its `build.sbt`. IntelliJ IDEA is the IDE used to open and edit it; IntelliJ is not required to generate a second project.

1. Install IntelliJ IDEA and its **Scala** plugin.
2. Install a JDK supported by your cluster. JDK 17 is a good local default for Spark 3.5.
3. In IntelliJ, select **File > Open** and open this directory.
4. Choose **Load SBT Project** when prompted.
5. Select the JDK in **File > Project Structure > Project SDK** and in the SBT settings.

The compatibility baseline is **Java 8 bytecode, Scala 2.12.15, and Spark 3.3.0**. This matches CDP Spark 3.3.0 while compiling only against public Spark APIs. The defaults can be overridden without editing the project:

```bash
sbt -Dspark.version=3.3.0 -Dscala.version=2.12.15 clean test package
```

## Runtime compatibility

One Scala 2.12 thin JAR is supported on:

- CDP Spark 3.3.0 running Java 8 or later
- Databricks runtimes using Spark 3.3, 3.4, or 3.5 with Scala 2.12 (including later JDKs)

At startup the application verifies Java, Scala, and Spark versions before it reads or writes data. It fails early with a clear message outside that contract.

Databricks runtimes based on Spark 4 use Scala 2.13, so they cannot safely share this JAR. They require a separate Scala 2.13 / Spark 4 artifact built and tested from the same source branch.

## Project structure

```text
build.sbt                         SBT build definition
conf/                             Example transfer configurations
deploy/                           Databricks and CDP submission examples
src/main/scala/.../config         Validated properties configuration
src/main/scala/.../core           Spark and DistCp transfer runners
src/main/scala/.../io             Hadoop filesystem and commit handling
src/main/scala/.../model          Domain models and manifest JSON
src/test/scala                    Unit tests
```

## Build

The normal output is a thin JAR because Spark, Hadoop, and Scala are supplied by Databricks/CDP:

```bash
sbt clean test package
```

Output:

```text
target/scala-2.12/adls-transfer-app_2.12-0.1.0-SNAPSHOT.jar
```

For a local development run, put Spark on SBT's runtime classpath:

```bash
sbt -Dspark.scope=compile "run --config conf/local-smoke.properties"
```

Do not use `spark.scope=compile` when producing the production thin JAR.

## Configuration

Copy the closest file from `conf/` and change its values. Configuration uses Java properties so it works without adding a runtime configuration library to the cluster JAR.

Important source kinds:

| `source.kind` | Purpose |
|---|---|
| `table` | Databricks or Hive table read through `spark.table` |
| `files` | Parquet, ORC, CSV, JSON, Delta, or another Spark data source path |
| `delta-cdf` | Databricks Delta Change Data Feed batch read |
| `distcp` | Physical HDFS-to-ADLS copy using the cluster's `hadoop distcp` command |

Every run writes to:

```text
<destination.basePath>/_staging/<run-id>
```

After validation succeeds, the staging directory is atomically renamed to:

```text
<destination.basePath>/snapshots/<run-id>
```

An immutable commit record is then written under:

```text
<destination.basePath>/_control/<transfer-id>/commits/<run-id>.properties
```

Consumers should only read snapshot paths referenced by commit records. They must never read `_staging`.

## Databricks example

1. Configure an ADLS external location through Unity Catalog using a managed identity.
2. Upload the JAR and a properties file to a location accessible to the job.
3. Create a JAR task whose main class is `com.example.adlstransfer.TransferApplication`.
4. Pass `--config <path-on-driver>` to the task.

Start with `conf/databricks-full.properties`. For incrementals, enable Delta CDF on the source and use `conf/databricks-cdf.properties`.

The worker intentionally contains no Azure storage secrets. Authentication belongs in Unity Catalog/storage credentials or cluster Hadoop configuration.

## CDP Hive example

Submit the same thin JAR through `spark-submit`. Build the release artifact with the Java 8 / Spark 3.3 baseline:

```bash
sbt -Dspark.version=3.3.0 -Dscala.version=2.12.15 clean test package
```

```bash
spark-submit \
  --class com.example.adlstransfer.TransferApplication \
  --master yarn \
  --deploy-mode cluster \
  adls-transfer-app_2.12-0.1.0-SNAPSHOT.jar \
  --config /etc/adls-transfer/orders.properties
```

The CDP cluster must have its ABFS connector and Entra OAuth credentials configured by the platform administrator. Use `conf/cdp-hive.properties` for logical table exports.

For raw/non-transactional HDFS paths, use `conf/cdp-distcp.properties`. Do **not** DistCp the underlying directories of Hive ACID tables; export those through a table-aware engine.

## Validation and publication behavior

The Spark path can validate:

- Source and destination row counts
- Source and destination Spark schema hashes
- A configurable minimum row count

The DistCp path validates source and destination file counts and total bytes. If validation fails, no snapshot is published. Failed staging data is retained by default for diagnosis and can be deleted by setting `publish.keepFailedStaging=false`.

Full row-count validation scans the source and destination and can be expensive. Disable it for very large routine incrementals after establishing less expensive domain-specific reconciliation outside this MVP.

## Production work still required

Before broad rollout, integrate this worker with your chosen scheduler/control API, secret and identity provisioning, alerting, data catalog, retention cleanup, and organization-specific reconciliation rules. Benchmark representative workloads before setting parallelism and output-file sizes.
