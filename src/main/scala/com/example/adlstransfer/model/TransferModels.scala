package com.example.adlstransfer.model

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant

final case class ValidationResult(valid: Boolean, messages: Seq[String])

final case class TransferResult(
    transferId: String,
    runId: String,
    snapshotPath: String,
    manifestPath: String,
    commitPath: String,
    startedAt: Instant,
    finishedAt: Instant,
    sourceRows: Option[Long],
    targetRows: Option[Long],
    sourceFiles: Option[Long],
    targetFiles: Option[Long],
    sourceBytes: Option[Long],
    targetBytes: Option[Long],
    sourceSchemaSha256: Option[String],
    targetSchemaSha256: Option[String],
    validation: ValidationResult
) {
  def toJson: String = Json.obj(Seq(
    "transferId" -> Json.quote(transferId),
    "runId" -> Json.quote(runId),
    "snapshotPath" -> Json.quote(snapshotPath),
    "manifestPath" -> Json.quote(manifestPath),
    "commitPath" -> Json.quote(commitPath),
    "startedAt" -> Json.quote(startedAt.toString),
    "finishedAt" -> Json.quote(finishedAt.toString),
    "validationPassed" -> validation.valid.toString
  ))
}

final case class TransferManifest(
    transferId: String,
    runId: String,
    sourcePlatform: String,
    sourceKind: String,
    sourceLocation: String,
    snapshotPath: String,
    outputFormat: String,
    startedAt: Instant,
    finishedAt: Instant,
    sourceRows: Option[Long],
    targetRows: Option[Long],
    sourceFiles: Option[Long],
    targetFiles: Option[Long],
    sourceBytes: Option[Long],
    targetBytes: Option[Long],
    sourceSchemaSha256: Option[String],
    targetSchemaSha256: Option[String],
    validation: ValidationResult
) {
  def toJson: String = Json.obj(Seq(
    "manifestVersion" -> "1",
    "transferId" -> Json.quote(transferId),
    "runId" -> Json.quote(runId),
    "sourcePlatform" -> Json.quote(sourcePlatform),
    "sourceKind" -> Json.quote(sourceKind),
    "sourceLocation" -> Json.quote(sourceLocation),
    "snapshotPath" -> Json.quote(snapshotPath),
    "outputFormat" -> Json.quote(outputFormat),
    "startedAt" -> Json.quote(startedAt.toString),
    "finishedAt" -> Json.quote(finishedAt.toString),
    "sourceRows" -> Json.optionalLong(sourceRows),
    "targetRows" -> Json.optionalLong(targetRows),
    "sourceFiles" -> Json.optionalLong(sourceFiles),
    "targetFiles" -> Json.optionalLong(targetFiles),
    "sourceBytes" -> Json.optionalLong(sourceBytes),
    "targetBytes" -> Json.optionalLong(targetBytes),
    "sourceSchemaSha256" -> Json.optionalString(sourceSchemaSha256),
    "targetSchemaSha256" -> Json.optionalString(targetSchemaSha256),
    "validationPassed" -> validation.valid.toString,
    "validationMessages" -> Json.array(validation.messages.map(Json.quote))
  ))
}

object Hashing {
  def sha256(value: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8))
    digest.map(byte => f"${byte & 0xff}%02x").mkString
  }
}

object Json {
  def quote(value: String): String = {
    val escaped = value.flatMap {
      case '"'  => "\\\""
      case '\\' => "\\\\"
      case '\b' => "\\b"
      case '\f' => "\\f"
      case '\n' => "\\n"
      case '\r' => "\\r"
      case '\t' => "\\t"
      case character if character < ' ' => f"\\u${character.toInt}%04x"
      case character => character.toString
    }
    s"\"$escaped\""
  }

  def optionalLong(value: Option[Long]): String = value.map(_.toString).getOrElse("null")

  def optionalString(value: Option[String]): String = value.map(quote).getOrElse("null")

  def array(values: Seq[String]): String = values.mkString("[", ",", "]")

  def obj(fields: Seq[(String, String)]): String =
    fields.map { case (key, value) => s"${quote(key)}:$value" }.mkString("{", ",", "}")
}

