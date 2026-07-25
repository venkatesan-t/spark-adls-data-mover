package com.example.adlstransfer.io

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class PathLayoutSpec extends AnyFunSuite with Matchers {
  test("builds immutable staging, snapshot, manifest, and commit paths") {
    val layout = PathLayout("abfss://landing@account.dfs.core.windows.net/orders", "sales/orders", "run-123")

    layout.stagingPath should endWith("/orders/_staging/run-123")
    layout.snapshotPath should endWith("/orders/snapshots/run-123")
    layout.manifestPathInSnapshot should endWith("/orders/snapshots/run-123/_transfer_manifest.json")
    layout.commitPath should endWith("/orders/_control/sales_orders/commits/run-123.properties")
  }
}

