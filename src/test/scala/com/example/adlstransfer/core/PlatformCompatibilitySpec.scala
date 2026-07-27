package com.example.adlstransfer.core

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class PlatformCompatibilitySpec extends AnyWordSpec with Matchers {
  "PlatformCompatibility" should {
    "accept CDP Spark 3.3 on Java 8 and Scala 2.12" in {
      noException should be thrownBy PlatformCompatibility.validate(
        PlatformCompatibility.RuntimeInfo(8, "2.12.15", "3.3.0.7.2.16.0-123")
      )
    }

    "accept a Spark 3.5 Databricks-style runtime on a later JDK" in {
      noException should be thrownBy PlatformCompatibility.validate(
        PlatformCompatibility.RuntimeInfo(17, "2.12.18", "3.5.2")
      )
    }

    "reject a Spark 4 Scala 2.13 runtime with an actionable error" in {
      val error = intercept[IllegalArgumentException] {
        PlatformCompatibility.validate(PlatformCompatibility.RuntimeInfo(17, "2.13.16", "4.0.0"))
      }
      error.getMessage should include("Scala 2.12")
    }

    "parse legacy and modern Java version strings" in {
      PlatformCompatibility.javaMajorVersion("1.8") shouldBe 8
      PlatformCompatibility.javaMajorVersion("17") shouldBe 17
    }
  }
}
