package com.example.adlstransfer.core

import com.example.adlstransfer.config.{SourceConfig, SourceKind}
import org.apache.spark.sql.{DataFrame, DataFrameReader, SparkSession}

object SourceReader {
  def read(spark: SparkSession, source: SourceConfig): DataFrame = {
    val dataFrame = source.kind match {
      case SourceKind.Table => tableReader(spark, source).table(source.table.get)
      case SourceKind.Files =>
        configured(spark.read.format(source.format), source).load(source.path.get)
      case SourceKind.DeltaCdf =>
        val reader = configured(
          spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", source.startingVersion.get.toString),
          source
        )
        val bounded = source.endingVersion
          .map(version => reader.option("endingVersion", version.toString))
          .getOrElse(reader)
        source.table.map(bounded.table).getOrElse(bounded.load(source.path.get))
      case SourceKind.DistCp =>
        throw new IllegalArgumentException("DistCp sources do not create a Spark DataFrame")
    }

    source.filter.map(dataFrame.where).getOrElse(dataFrame)
  }

  private def tableReader(spark: SparkSession, source: SourceConfig): DataFrameReader = {
    val reader = configured(spark.read, source)
    source.versionAsOf
      .map(version => reader.option("versionAsOf", version.toString))
      .getOrElse(reader)
  }

  private def configured(reader: DataFrameReader, source: SourceConfig): DataFrameReader =
    source.options.foldLeft(reader) { case (current, (key, value)) => current.option(key, value) }
}

