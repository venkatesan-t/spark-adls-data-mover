package com.example.adlstransfer.config

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class TransferConfigSpec extends AnyFunSuite with Matchers {
  test("loads a table transfer and prefixed options") {
    val config = load(
      """
        |transfer.id=orders
        |source.platform=databricks
        |source.kind=table
        |source.table=main.sales.orders
        |source.options.mergeSchema=false
        |destination.basePath=abfss://landing@account.dfs.core.windows.net/orders/
        |destination.partitionBy=order_date, region
        |destination.options.parquet.block.size=268435456
        |spark.config.spark.sql.session.timeZone=UTC
        |""".stripMargin
    )

    config.id shouldBe "orders"
    config.source.kind shouldBe SourceKind.Table
    config.source.options should contain("mergeSchema" -> "false")
    config.destination.basePath shouldBe "abfss://landing@account.dfs.core.windows.net/orders"
    config.destination.partitionBy shouldBe Seq("order_date", "region")
    config.destination.options should contain("parquet.block.size" -> "268435456")
    config.sparkConfig should contain("spark.sql.session.timeZone" -> "UTC")
  }

  test("requires a starting version for delta CDF") {
    val error = intercept[IllegalArgumentException] {
      load(
        """
          |transfer.id=orders-cdf
          |source.kind=delta-cdf
          |source.table=main.sales.orders
          |destination.basePath=abfss://landing@account.dfs.core.windows.net/orders
          |""".stripMargin
      )
    }

    error.getMessage should include("source.startingVersion")
  }

  test("rejects an ending CDF version before the starting version") {
    val error = intercept[IllegalArgumentException] {
      load(
        """
          |transfer.id=orders-cdf
          |source.kind=delta-cdf
          |source.table=main.sales.orders
          |source.startingVersion=20
          |source.endingVersion=19
          |destination.basePath=abfss://landing@account.dfs.core.windows.net/orders
          |""".stripMargin
      )
    }

    error.getMessage should include("endingVersion")
  }

  private def load(value: String): TransferConfig = {
    val input = new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8))
    TransferConfig.load(input)
  }
}

