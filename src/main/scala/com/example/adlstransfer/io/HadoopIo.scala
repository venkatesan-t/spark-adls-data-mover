package com.example.adlstransfer.io

import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.util.Properties

import com.example.adlstransfer.config.TransferConfig
import com.example.adlstransfer.model.TransferManifest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{ContentSummary, FileSystem, Path}

final case class PathLayout(basePath: String, transferId: String, runId: String) {
  val stagingPath: String = s"$basePath/_staging/$runId"
  val snapshotPath: String = s"$basePath/snapshots/$runId"
  val manifestPathInStaging: String = s"$stagingPath/_transfer_manifest.json"
  val manifestPathInSnapshot: String = s"$snapshotPath/_transfer_manifest.json"
  val commitPath: String = s"$basePath/_control/${PathLayout.safe(transferId)}/commits/$runId.properties"
}

object PathLayout {
  private[io] def safe(value: String): String = value.replaceAll("[^A-Za-z0-9._-]", "_")
}

final class HadoopIo(configuration: Configuration) {
  def exists(path: String): Boolean = fileSystem(path).exists(new Path(path))

  def ensureAbsent(path: String): Unit =
    require(!exists(path), s"Refusing to overwrite existing path: $path")

  def contentSummary(path: String): ContentSummary =
    fileSystem(path).getContentSummary(new Path(path))

  def writeUtf8(path: String, value: String, overwrite: Boolean): Unit = {
    val target = new Path(path)
    val fs = target.getFileSystem(configuration)
    Option(target.getParent).foreach(fs.mkdirs)
    val output = fs.create(target, overwrite)
    val writer = new OutputStreamWriter(output, StandardCharsets.UTF_8)
    try writer.write(value)
    finally writer.close()
  }

  def writeProperties(path: String, properties: Properties): Unit = {
    val target = new Path(path)
    val fs = target.getFileSystem(configuration)
    Option(target.getParent).foreach(fs.mkdirs)
    val output = fs.create(target, false)
    try properties.store(output, "Immutable ADLS transfer commit")
    finally output.close()
  }

  def publishDirectory(stagingPath: String, snapshotPath: String): Unit = {
    val staging = new Path(stagingPath)
    val snapshot = new Path(snapshotPath)
    val stagingFs = staging.getFileSystem(configuration)
    val snapshotFs = snapshot.getFileSystem(configuration)
    require(stagingFs.getUri == snapshotFs.getUri,
      s"Staging and snapshot must use the same filesystem: ${stagingFs.getUri} != ${snapshotFs.getUri}")
    require(stagingFs.exists(staging), s"Staging path does not exist: $stagingPath")
    require(!snapshotFs.exists(snapshot), s"Snapshot already exists: $snapshotPath")
    Option(snapshot.getParent).foreach(snapshotFs.mkdirs)
    require(stagingFs.rename(staging, snapshot), s"Atomic publish rename failed: $stagingPath -> $snapshotPath")
  }

  def deleteNewStaging(path: String): Unit = {
    val target = new Path(path)
    val fs = target.getFileSystem(configuration)
    if (fs.exists(target)) require(fs.delete(target, true), s"Could not delete failed staging path: $path")
  }

  def writeManifest(path: String, manifest: TransferManifest): Unit =
    writeUtf8(path, manifest.toJson + System.lineSeparator(), overwrite = false)

  def writeCommit(config: TransferConfig, layout: PathLayout, manifest: TransferManifest): Unit = {
    val properties = new Properties()
    properties.setProperty("transfer.id", config.id)
    properties.setProperty("run.id", layout.runId)
    properties.setProperty("source.platform", config.source.platform)
    properties.setProperty("source.kind", config.source.kind.value)
    properties.setProperty("source.location", config.source.location)
    config.source.versionAsOf.foreach(value => properties.setProperty("source.versionAsOf", value.toString))
    config.source.startingVersion.foreach(value => properties.setProperty("source.startingVersion", value.toString))
    config.source.endingVersion.foreach(value => properties.setProperty("source.endingVersion", value.toString))
    properties.setProperty("destination.snapshotPath", layout.snapshotPath)
    properties.setProperty("destination.manifestPath", layout.manifestPathInSnapshot)
    properties.setProperty("published.at", manifest.finishedAt.toString)
    properties.setProperty("validation.passed", manifest.validation.valid.toString)
    writeProperties(layout.commitPath, properties)
  }

  private def fileSystem(path: String): FileSystem = new Path(path).getFileSystem(configuration)
}

