package com.example.adlstransfer.core

import org.apache.spark.sql.SparkSession

/**
  * Guards the runtime contract for the Spark 3 / Scala 2.12 transfer artifact.
  *
  * The artifact is compiled to Java 8 bytecode for CDP Spark 3.3.0. It may run
  * on later JDKs, but it deliberately rejects Spark 4 / Scala 2.13 because
  * those runtimes require a separately compiled artifact.
  */
object PlatformCompatibility {
  private val SupportedScalaBinaryVersion = "2.12"
  private val MinimumSparkMinorVersion = 3
  private val MaximumSparkMinorVersion = 5

  final case class RuntimeInfo(javaMajor: Int, scalaVersion: String, sparkVersion: String)

  def validate(spark: SparkSession): Unit =
    validate(RuntimeInfo(
      javaMajor = javaMajorVersion(System.getProperty("java.specification.version", "unknown")),
      scalaVersion = util.Properties.versionNumberString,
      sparkVersion = spark.version
    ))

  def validate(runtime: RuntimeInfo): Unit = {
    require(runtime.javaMajor >= 8,
      s"Java 8 or later is required, but found Java ${runtime.javaMajor}.")

    require(runtime.scalaVersion.startsWith(SupportedScalaBinaryVersion + "."),
      s"This artifact requires Scala $SupportedScalaBinaryVersion, but found ${runtime.scalaVersion}. " +
        "Use a separately built Scala 2.13 artifact for Spark 4 runtimes.")

    val (major, minor) = sparkMajorMinor(runtime.sparkVersion)
    require(major == 3 && minor >= MinimumSparkMinorVersion && minor <= MaximumSparkMinorVersion,
      s"This artifact supports Spark 3.$MinimumSparkMinorVersion through Spark 3.$MaximumSparkMinorVersion, " +
        s"but found ${runtime.sparkVersion}. Build the matching compatibility artifact for this runtime.")
  }

  private[core] def javaMajorVersion(value: String): Int = {
    val numeric = value match {
      case version if version.startsWith("1.") => version.stripPrefix("1.").takeWhile(_.isDigit)
      case version => version.takeWhile(_.isDigit)
    }
    require(numeric.nonEmpty, s"Unable to determine the Java version from '$value'.")
    numeric.toInt
  }

  private[core] def sparkMajorMinor(value: String): (Int, Int) = value match {
    case SparkVersion(major, minor) => (major.toInt, minor.toInt)
    case _ => throw new IllegalArgumentException(
      s"Unable to determine the Spark major/minor version from '$value'.")
  }

  private val SparkVersion = """^(\d+)\.(\d+)\.\d+.*$""".r
}
