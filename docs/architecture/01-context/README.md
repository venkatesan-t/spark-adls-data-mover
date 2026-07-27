# C4 Level 1 — System Context

## Background

This repository is a **Scala / SBT Spark application** that publishes consistent datasets to **Azure Data Lake Storage Gen2 (ADLS Gen2 / ABFS)**.

It is a **data-plane worker**, not a scheduler or control plane:

| Responsibility | Owned by this JAR? | Owned elsewhere? |
|---|---|---|
| Load transfer config | Yes | — |
| Read source data | Yes | — |
| Stage, validate, publish snapshots | Yes | — |
| Write commit records | Yes | — |
| Schedule runs | No | Databricks Workflows, Airflow, ADF, Control-M, internal API |
| Store secrets / identities | No | Unity Catalog, cluster Hadoop/OAuth config |
| Catalog / retention / alerting | No | Platform services |

Supported source patterns:

1. Databricks tables → ADLS (Spark SQL / Delta)
2. CDP Hive tables → ADLS (Spark SQL)
3. File paths (Parquet/ORC/CSV/JSON/Delta) → ADLS
4. Delta Change Data Feed (CDF) → ADLS
5. HDFS paths via DistCp → ADLS (not Hive ACID directories)

Build contract (details in [`../../COMPATIBILITY_PLAN.md`](../../COMPATIBILITY_PLAN.md)):

- Thin JAR: Spark / Hadoop / ABFS / Delta come from the cluster
- Baseline: **Scala 2.12.15**, **Spark 3.3.0**, **Java 8 bytecode**
- Same artifact for Databricks Spark 3.3–3.5 (Scala 2.12)
- Spark 4 / Scala 2.13 needs a **separate future artifact**

## Problem being solved

Platform teams need a **repeatable, auditable publish step** from Databricks or CDP into a shared ADLS landing zone.

Without this worker, teams tend to overwrite destinations in place, let consumers read half-written folders, embed secrets in job code, and diverge CDP vs Databricks transfer logic.

This app standardizes:

```text
configure → read → stage → validate → atomic publish → immutable commit
```

## Intuition before details

Each run produces a **new immutable snapshot directory**, like a git commit — not an in-place edit.

1. Work happens under `_staging/<run-id>` (private).
2. Checks must pass (rows/schema or files/bytes).
3. Staging is renamed to `snapshots/<run-id>` on the same filesystem.
4. A commit file under `_control/.../commits/` points consumers at that snapshot.

If validation fails, **no snapshot is published**. Staging may be kept for diagnosis.

## System context diagram

```mermaid
C4Context
  title ADLS Transfer Application — System Context

  Person(operator, "Data / Platform Engineer", "Configures transfers and submits jobs")
  Person(consumer, "Downstream Consumer", "Reads published snapshots via commit pointers")

  System(worker, "ADLS Transfer Application", "Thin JAR data-plane worker: stage, validate, publish, commit")

  System_Ext(scheduler, "Job Scheduler", "Databricks Workflows, Airflow, ADF, Control-M, or internal API")
  System_Ext(databricks, "Azure Databricks", "Tables / Delta / CDF on Spark 3.x Scala 2.12")
  System_Ext(cdp, "CDP (Hive / HDFS / Spark)", "Hive tables or HDFS paths on Spark 3.3")
  System_Ext(adls, "ADLS Gen2", "Landing zone: staging, snapshots, control commits")
  System_Ext(identity, "Identity / Storage Auth", "Unity Catalog, managed identity, Entra OAuth / ABFS")

  Rel(operator, scheduler, "Defines schedule and config path")
  Rel(scheduler, worker, "spark-submit / JAR task --config")
  Rel(worker, databricks, "Reads tables / files / CDF")
  Rel(worker, cdp, "Reads Hive tables or DistCp from HDFS")
  Rel(worker, adls, "Writes staging, snapshots, manifests, commits")
  Rel(worker, identity, "Uses cluster-provided credentials (no secrets in JAR)")
  Rel(consumer, adls, "Reads snapshot paths referenced by commits")
```

### Context notes

- The worker is **invoked**, not always-on.
- Auth is **outside** the JAR.
- Consumers must never read `_staging`; only paths referenced by commits.

## Domain vocabulary

| Term | Meaning |
|---|---|
| `transfer.id` | Stable logical transfer name |
| `runId` | Unique per execution: timestamp + 8 hex chars |
| Staging | `<base>/_staging/<runId>` |
| Snapshot | `<base>/snapshots/<runId>` |
| Manifest | `_transfer_manifest.json` inside staging/snapshot |
| Commit | `<base>/_control/<safe-id>/commits/<runId>.properties` |
| Source kind | `table`, `files`, `delta-cdf`, or `distcp` |

## Next

[02-containers/](../02-containers/README.md) — deployable units and platform boundaries.
