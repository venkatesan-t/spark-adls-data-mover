# CDP and Databricks compatibility plan

## Target contract

The first production artifact targets CDP Spark 3.3.0, Scala 2.12, and Java 8 bytecode. It is a thin JAR: Spark, Hadoop, ABFS, and Delta capabilities are supplied by the target cluster.

The same artifact is intended for Databricks runtimes using Spark 3.3 through 3.5 and Scala 2.12. Java 17 runtimes remain compatible because Java 8 bytecode runs on later JDKs.

Spark 4 / Scala 2.13 is intentionally outside this artifact's compatibility contract. Deliver it as a second artifact after a dedicated Scala 2.13 build and test lane is added.

## Delivery sequence

1. Keep the shared transfer code limited to public Spark 3 APIs and provider-neutral Hadoop filesystem APIs.
2. Compile the thin JAR against Spark 3.3.0 and Scala 2.12.15, targeting JVM 1.8 bytecode.
3. Validate Java, Scala, and Spark at application startup so an unsupported cluster fails before a transfer begins.
4. Run unit tests against Spark 3.3.0, then run smoke transfers in CDP Spark 3.3.0 and each supported Databricks runtime line.
5. Add an integration matrix for CDP Hive table export, CDP HDFS DistCp, Databricks table export, and Databricks Delta CDF.
6. When Spark 4 is required, add a Scala 2.13 build profile/artifact and repeat the integration matrix; do not mix Spark 3 and Spark 4 dependencies in one JAR.

## Environment matrix

| Environment | Artifact | Required validation |
| --- | --- | --- |
| CDP on-prem | Scala 2.12, Spark 3.3.0, Java 8 bytecode | Hive table and HDFS DistCp to ABFS |
| Databricks Spark 3 | Same Scala 2.12 artifact | Table, Parquet, and Delta CDF to ADLS |
| Databricks Spark 4 | Future Scala 2.13 artifact | Separate compatibility and regression suite |
