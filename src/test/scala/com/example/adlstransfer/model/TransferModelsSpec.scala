package com.example.adlstransfer.model

import java.time.Instant

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class TransferModelsSpec extends AnyFunSuite with Matchers {
  test("escapes JSON strings") {
    Json.quote("a\"b\\c\n") shouldBe "\"a\\\"b\\\\c\\n\""
  }

  test("creates deterministic SHA-256 values") {
    Hashing.sha256("abc") shouldBe "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  }

  test("manifest JSON contains validation and null metrics") {
    val manifest = TransferManifest(
      transferId = "orders",
      runId = "run-1",
      sourcePlatform = "databricks",
      sourceKind = "table",
      sourceLocation = "main.sales.orders",
      snapshotPath = "abfss://container@account/snapshots/run-1",
      outputFormat = "parquet",
      startedAt = Instant.parse("2026-07-24T00:00:00Z"),
      finishedAt = Instant.parse("2026-07-24T00:01:00Z"),
      sourceRows = Some(10),
      targetRows = Some(10),
      sourceFiles = None,
      targetFiles = None,
      sourceBytes = None,
      targetBytes = None,
      sourceSchemaSha256 = Some("abc"),
      targetSchemaSha256 = Some("abc"),
      validation = ValidationResult(valid = true, Seq.empty)
    )

    manifest.toJson should include("\"validationPassed\":true")
    manifest.toJson should include("\"sourceFiles\":null")
  }
}

