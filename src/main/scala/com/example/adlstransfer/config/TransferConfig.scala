package com.example.adlstransfer.config

import java.io.{FileInputStream, InputStream}
import java.util.Properties

import scala.collection.JavaConverters._
import scala.util.Try

sealed trait SourceKind { def value: String }

object SourceKind {
  case object Table extends SourceKind { val value = "table" }
  case object Files extends SourceKind { val value = "files" }
  case object DeltaCdf extends SourceKind { val value = "delta-cdf" }
  case object DistCp extends SourceKind { val value = "distcp" }

  def parse(value: String): SourceKind = value.trim.toLowerCase match {
    case Table.value    => Table
    case Files.value    => Files
    case DeltaCdf.value => DeltaCdf
    case DistCp.value   => DistCp
    case other => throw new IllegalArgumentException(
      s"Unsupported source.kind '$other'. Expected table, files, delta-cdf, or distcp."
    )
  }
}

final case class SourceConfig(
    platform: String,
    kind: SourceKind,
    table: Option[String],
    path: Option[String],
    format: String,
    filter: Option[String],
    versionAsOf: Option[Long],
    startingVersion: Option[Long],
    endingVersion: Option[Long],
    options: Map[String, String]
) {
  def location: String = table.orElse(path).getOrElse("unknown")
}

final case class DestinationConfig(
    basePath: String,
    format: String,
    compression: Option[String],
    partitionBy: Seq[String],
    maxRecordsPerFile: Option[Long],
    options: Map[String, String]
)

final case class ValidationConfig(
    count: Boolean,
    schema: Boolean,
    minimumRows: Long
)

final case class PublishConfig(keepFailedStaging: Boolean)

final case class DistCpConfig(
    hadoopCommand: String,
    mappers: Option[Int],
    arguments: Seq[String]
)

final case class TransferConfig(
    id: String,
    appName: String,
    source: SourceConfig,
    destination: DestinationConfig,
    validation: ValidationConfig,
    publish: PublishConfig,
    distCp: DistCpConfig,
    sparkMaster: Option[String],
    sparkConfig: Map[String, String]
)

object TransferConfig {
  def load(path: String): TransferConfig = {
    val input = new FileInputStream(path)
    try load(input)
    finally input.close()
  }

  def load(input: InputStream): TransferConfig = {
    val properties = new Properties()
    properties.load(input)
    fromProperties(properties)
  }

  def fromProperties(p: Properties): TransferConfig = {
    val id = required(p, "transfer.id")
    val kind = SourceKind.parse(required(p, "source.kind"))

    val source = SourceConfig(
      platform = optional(p, "source.platform").getOrElse("unknown"),
      kind = kind,
      table = optional(p, "source.table"),
      path = optional(p, "source.path"),
      format = optional(p, "source.format").getOrElse("parquet"),
      filter = optional(p, "source.filter"),
      versionAsOf = optionalLong(p, "source.versionAsOf"),
      startingVersion = optionalLong(p, "source.startingVersion"),
      endingVersion = optionalLong(p, "source.endingVersion"),
      options = prefixed(p, "source.options.")
    )

    validateSource(source)

    val basePath = required(p, "destination.basePath").stripSuffix("/")
    require(basePath.nonEmpty, "destination.basePath cannot be root or empty")

    val destination = DestinationConfig(
      basePath = basePath,
      format = optional(p, "destination.format").getOrElse("parquet"),
      compression = optional(p, "destination.compression"),
      partitionBy = csv(optional(p, "destination.partitionBy")),
      maxRecordsPerFile = optionalLong(p, "destination.maxRecordsPerFile"),
      options = prefixed(p, "destination.options.")
    )

    destination.maxRecordsPerFile.foreach { value =>
      require(value > 0, "destination.maxRecordsPerFile must be greater than zero")
    }

    TransferConfig(
      id = id,
      appName = optional(p, "transfer.appName").getOrElse(s"adls-transfer-$id"),
      source = source,
      destination = destination,
      validation = ValidationConfig(
        count = boolean(p, "validation.count", default = true),
        schema = boolean(p, "validation.schema", default = true),
        minimumRows = optionalLong(p, "validation.minimumRows").getOrElse(0L)
      ),
      publish = PublishConfig(
        keepFailedStaging = boolean(p, "publish.keepFailedStaging", default = true)
      ),
      distCp = DistCpConfig(
        hadoopCommand = optional(p, "distcp.hadoopCommand").getOrElse("hadoop"),
        mappers = optionalInt(p, "distcp.mappers"),
        arguments = csv(optional(p, "distcp.arguments"))
      ),
      sparkMaster = optional(p, "spark.master"),
      sparkConfig = prefixed(p, "spark.config.")
    )
  }

  private def validateSource(source: SourceConfig): Unit = source.kind match {
    case SourceKind.Table =>
      require(source.table.nonEmpty, "source.table is required when source.kind=table")
    case SourceKind.Files =>
      require(source.path.nonEmpty, "source.path is required when source.kind=files")
    case SourceKind.DeltaCdf =>
      require(source.table.nonEmpty || source.path.nonEmpty,
        "source.table or source.path is required when source.kind=delta-cdf")
      require(source.startingVersion.nonEmpty,
        "source.startingVersion is required when source.kind=delta-cdf")
      for {
        start <- source.startingVersion
        end <- source.endingVersion
      } require(end >= start, "source.endingVersion must be greater than or equal to source.startingVersion")
    case SourceKind.DistCp =>
      require(source.path.nonEmpty, "source.path is required when source.kind=distcp")
  }

  private def required(p: Properties, key: String): String =
    optional(p, key).getOrElse(throw new IllegalArgumentException(s"Missing required property: $key"))

  private def optional(p: Properties, key: String): Option[String] =
    Option(p.getProperty(key)).map(_.trim).filter(_.nonEmpty)

  private def optionalLong(p: Properties, key: String): Option[Long] =
    optional(p, key).map(value => parseNumber(key, value, _.toLong))

  private def optionalInt(p: Properties, key: String): Option[Int] =
    optional(p, key).map(value => parseNumber(key, value, _.toInt))

  private def parseNumber[A](key: String, value: String, parse: String => A): A =
    Try(parse(value)).getOrElse(throw new IllegalArgumentException(s"Property $key must be numeric, but was '$value'"))

  private def boolean(p: Properties, key: String, default: Boolean): Boolean =
    optional(p, key).map(_.toLowerCase).map {
      case "true"  => true
      case "false" => false
      case other => throw new IllegalArgumentException(s"Property $key must be true or false, but was '$other'")
    }.getOrElse(default)

  private def csv(value: Option[String]): Seq[String] =
    value.toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)

  private def prefixed(p: Properties, prefix: String): Map[String, String] =
    p.stringPropertyNames().asScala
      .filter(_.startsWith(prefix))
      .map(key => key.stripPrefix(prefix) -> p.getProperty(key).trim)
      .toMap
}

