package com.example.adlstransfer.core

import java.time.Instant

import com.example.adlstransfer.config.TransferConfig
import com.example.adlstransfer.io.{HadoopIo, PathLayout}
import com.example.adlstransfer.model.{TransferManifest, TransferResult}
import org.apache.hadoop.conf.Configuration

final class DistCpTransferRunner(configuration: Configuration) {
  def run(config: TransferConfig, runId: String): TransferResult = {
    val startedAt = Instant.now()
    val layout = PathLayout(config.destination.basePath, config.id, runId)
    val hadoopIo = new HadoopIo(configuration)
    hadoopIo.ensureAbsent(layout.stagingPath)
    hadoopIo.ensureAbsent(layout.snapshotPath)
    hadoopIo.ensureAbsent(layout.commitPath)

    try {
      val command = Seq(config.distCp.hadoopCommand, "distcp") ++
        config.distCp.mappers.toSeq.flatMap(value => Seq("-m", value.toString)) ++
        config.distCp.arguments ++
        Seq(config.source.path.get, layout.stagingPath)

      val process = new ProcessBuilder(command: _*).inheritIO().start()
      val exitCode = process.waitFor()
      require(exitCode == 0, s"DistCp exited with code $exitCode")

      val sourceSummary = hadoopIo.contentSummary(config.source.path.get)
      val targetSummary = hadoopIo.contentSummary(layout.stagingPath)
      val validation = Validation.distCp(
        config.validation.count,
        sourceSummary.getFileCount,
        targetSummary.getFileCount,
        sourceSummary.getLength,
        targetSummary.getLength
      )
      val finishedAt = Instant.now()
      val manifest = TransferManifest(
        transferId = config.id,
        runId = runId,
        sourcePlatform = config.source.platform,
        sourceKind = config.source.kind.value,
        sourceLocation = config.source.location,
        snapshotPath = layout.snapshotPath,
        outputFormat = "original",
        startedAt = startedAt,
        finishedAt = finishedAt,
        sourceRows = None,
        targetRows = None,
        sourceFiles = Some(sourceSummary.getFileCount),
        targetFiles = Some(targetSummary.getFileCount),
        sourceBytes = Some(sourceSummary.getLength),
        targetBytes = Some(targetSummary.getLength),
        sourceSchemaSha256 = None,
        targetSchemaSha256 = None,
        validation = validation
      )

      hadoopIo.writeManifest(layout.manifestPathInStaging, manifest)
      require(validation.valid, validation.messages.mkString("DistCp validation failed: ", "; ", ""))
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
        None,
        None,
        Some(sourceSummary.getFileCount),
        Some(targetSummary.getFileCount),
        Some(sourceSummary.getLength),
        Some(targetSummary.getLength),
        None,
        None,
        validation
      )
    } catch {
      case error: Throwable =>
        if (!config.publish.keepFailedStaging) hadoopIo.deleteNewStaging(layout.stagingPath)
        throw error
    }
  }
}

