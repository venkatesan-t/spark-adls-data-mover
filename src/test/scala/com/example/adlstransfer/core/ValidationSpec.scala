package com.example.adlstransfer.core

import com.example.adlstransfer.config.ValidationConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class ValidationSpec extends AnyFunSuite with Matchers {
  test("passes matching Spark metrics") {
    val result = Validation.spark(
      ValidationConfig(count = true, schema = true, minimumRows = 1),
      sourceRows = Some(10),
      targetRows = Some(10),
      sourceSchema = Some("abc"),
      targetSchema = Some("abc")
    )

    result.valid shouldBe true
    result.messages shouldBe empty
  }

  test("reports row and schema mismatches") {
    val result = Validation.spark(
      ValidationConfig(count = true, schema = true, minimumRows = 1),
      sourceRows = Some(10),
      targetRows = Some(9),
      sourceSchema = Some("abc"),
      targetSchema = Some("def")
    )

    result.valid shouldBe false
    result.messages should have size 2
  }

  test("validates DistCp file count and bytes") {
    Validation.distCp(validateCount = true, 3, 3, 100, 100).valid shouldBe true
    Validation.distCp(validateCount = true, 3, 2, 100, 90).messages should have size 2
  }
}

