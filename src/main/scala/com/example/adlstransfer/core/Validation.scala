package com.example.adlstransfer.core

import com.example.adlstransfer.config.ValidationConfig
import com.example.adlstransfer.model.ValidationResult

object Validation {
  def spark(
      config: ValidationConfig,
      sourceRows: Option[Long],
      targetRows: Option[Long],
      sourceSchema: Option[String],
      targetSchema: Option[String]
  ): ValidationResult = {
    val messages = Seq(
      if (config.count && sourceRows != targetRows)
        Some(s"Row-count mismatch: source=${sourceRows.getOrElse("unknown")}, target=${targetRows.getOrElse("unknown")}")
      else None,
      if (config.count && targetRows.exists(_ < config.minimumRows))
        Some(s"Target row count ${targetRows.get} is below minimum ${config.minimumRows}")
      else None,
      if (config.schema && sourceSchema != targetSchema)
        Some(s"Schema hash mismatch: source=${sourceSchema.getOrElse("unknown")}, target=${targetSchema.getOrElse("unknown")}")
      else None
    ).flatten

    ValidationResult(messages.isEmpty, messages)
  }

  def distCp(
      validateCount: Boolean,
      sourceFiles: Long,
      targetFiles: Long,
      sourceBytes: Long,
      targetBytes: Long
  ): ValidationResult = {
    val messages = if (!validateCount) Seq.empty else Seq(
      if (sourceFiles != targetFiles)
        Some(s"File-count mismatch: source=$sourceFiles, target=$targetFiles") else None,
      if (sourceBytes != targetBytes)
        Some(s"Byte-count mismatch: source=$sourceBytes, target=$targetBytes") else None
    ).flatten
    ValidationResult(messages.isEmpty, messages)
  }
}

