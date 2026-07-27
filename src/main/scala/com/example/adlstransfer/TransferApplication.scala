package com.example.adlstransfer

import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.time.Instant
import java.util.UUID

import com.example.adlstransfer.config.{SourceKind, TransferConfig}
import com.example.adlstransfer.core.{DistCpTransferRunner, PlatformCompatibility, SparkTransferRunner}
import com.example.adlstransfer.model.TransferResult
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.SparkSession

object TransferApplication {
  private val RunIdFormat = DateTimeFormatter
    .ofPattern("yyyyMMdd'T'HHmmssSSS'Z'")
    .withZone(ZoneOffset.UTC)

  def main(arguments: Array[String]): Unit = {
    val configPath = parseConfigPath(arguments)
    val config = TransferConfig.load(configPath)
    val runId = newRunId()

    val result = if (config.source.kind == SourceKind.DistCp) {
      new DistCpTransferRunner(new Configuration()).run(config, runId)
    } else {
      runSpark(config, runId)
    }

    println(result.toJson)
  }

  private def runSpark(config: TransferConfig, runId: String): TransferResult = {
    val builder = SparkSession.builder().appName(config.appName)
    config.sparkMaster.foreach(builder.master)
    config.sparkConfig.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    try {
      PlatformCompatibility.validate(spark)
      new SparkTransferRunner(spark).run(config, runId)
    }
    finally spark.stop()
  }

  private def parseConfigPath(arguments: Array[String]): String = arguments.toList match {
    case "--config" :: path :: Nil => path
    case _ => throw new IllegalArgumentException(
      "Usage: TransferApplication --config <transfer.properties>"
    )
  }

  private def newRunId(): String =
    s"${RunIdFormat.format(Instant.now())}-${UUID.randomUUID().toString.take(8)}"
}
