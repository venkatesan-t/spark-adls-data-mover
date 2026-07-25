package com.example.adlstransfer.core

import java.time.Instant

import com.example.adlstransfer.config.TransferConfig
import com.example.adlstransfer.io.{HadoopIo, PathLayout}
import com.example.adlstransfer.model.{Hashing, TransferManifest, TransferResult}
import org.apache.spark.sql.{DataFrame, DataFrameWriter, Row, SparkSession}

final class SparkTransferRunner(spark: SparkSession) {
  def run(config: TransferConfig, runId: String): TransferResult = {
    val startedAt = Instant.now()
    val layout = PathLayout(config.destination.basePath, config.id, runId)
    val hadoopIo = new HadoopIo(spark.sparkContext.hadoopConfiguration)
    hadoopIo.ensureAbsent(layout.stagingPath)
    hadoopIo.ensureAbsent(layout.snapshotPath)
    hadoopIo.ensureAbsent(layout.commitPath)

    try {
      val source = SourceReader.read(spark, config.source)
      val sourceSchema = Some(Hashing.sha256(source.schema.json))
      val sourceRows = if (config.validation.count) Some(source.count()) else None

      write(source, config, layout.stagingPath)

      val target = spark.read.format(config.destination.format).load(layout.stagingPath)
      val targetSchema = Some(Hashing.sha256(target.schema.json))
      val targetRows = if (config.validation.count) Some(target.count()) else None
      val validation = Validation.spark(
        config.validation,
        sourceRows,
        targetRows,
        sourceSchema,
        targetSchema
      )

      val finishedAt = Instant.now()
      val manifest = TransferManifest(
        transferId = config.id,
        runId = runId,
        sourcePlatform = config.source.platform,
        sourceKind = config.source.kind.value,
        sourceLocation = config.source.location,
        snapshotPath = layout.snapshotPath,
        outputFormat = config.destination.format,
        startedAt = startedAt,
        finishedAt = finishedAt,
        sourceRows = sourceRows,
        targetRows = targetRows,
        sourceFiles = None,
        targetFiles = None,
        sourceBytes = None,
        targetBytes = None,
        sourceSchemaSha256 = sourceSchema,
        targetSchemaSha256 = targetSchema,
        validation = validation
      )

      hadoopIo.writeManifest(layout.manifestPathInStaging, manifest)
      require(validation.valid, validation.messages.mkString("Transfer validation failed: ", "; ", ""))
      hadoopIo.publishDirectory(layout.stagingPath, layout.snapshotPath)
      hadoopIo.writeCommit(config, layout, manifest)

      TransferResult(
        config.id,
        runId,
        layout.snapshotPath,
        layout.manifestPathInSnapshot,
        layout.commitPath,
        startedAt,
        finishedAt,
        sourceRows,
        targetRows,
        None,
        None,
        None,
        None,
        sourceSchema,
        targetSchema,
        validation
      )
    } catch {
      case error: Throwable =>
        if (!config.publish.keepFailedStaging) hadoopIo.deleteNewStaging(layout.stagingPath)
        throw error
    }
  }

  private def write(source: DataFrame, config: TransferConfig, path: String): Unit = {
    val destination = config.destination
    val baseWriter = source.write
      .format(destination.format)
      .mode("errorifexists")

    val compressed = destination.compression
      .map(value => baseWriter.option("compression", value))
      .getOrElse(baseWriter)

    val sized = destination.maxRecordsPerFile
      .map(value => compressed.option("maxRecordsPerFile", value.toString))
      .getOrElse(compressed)

    val configured = destination.options.foldLeft(sized) {
      case (current, (key, value)) => current.option(key, value)
    }

    val partitioned = if (destination.partitionBy.nonEmpty)
      configured.partitionBy(destination.partitionBy: _*)
    else configured

    partitioned.save(path)
  }
}

