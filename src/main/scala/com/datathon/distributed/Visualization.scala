package com.datathon.distributed

import org.apache.spark.sql.Dataset
import vegas._
import vegas.render.HTMLRenderer

/**
 * Visualization module for Datathon 2026.
 *
 * Generates Vega‑Lite charts from Typed Datasets and renders them as
 * HTML that can be displayed in Almond (Jupyter), Apache Zeppelin,
 * or Databricks notebooks.
 *
 * IMPORTANT — large datasets:
 * Vegas collects data to the driver.  The `withData` and `withDataFrame`
 * methods should receive a sample or an aggregated dataset, never the
 * full multi‑partition Dataset.  This module limits rows to 10 000 by
 * default and aggregates to daily grain before plotting.
 */
object Visualization {

  /** Alias matching the user‑facing API name. */
  type DailySales = DailyNetRevenue

  // ────────────────────────────────────────────────────────
  // 1.  Primary visualization: Daily Net Revenue time‑series
  // ────────────────────────────────────────────────────────

  /**
   * Returns a Vega‑Lite line chart of daily net revenue.
   *
   * @param dailyRevenue  a typed Dataset of [[DailyNetRevenue]], typically
   *                      the output of `DistributedProcessor.computeDailyNetRevenue`.
   * @return a Vegas spec ready for `.html.pageHTML` / `.html.frameHTML`.
   */
  def visualizeDailyRevenue(
    dailyRevenue: Dataset[DailyNetRevenue]
  ): vegas.spec.Spec.ExtendedUnitSpec = {
    import dailyRevenue.sparkSession.implicits._

    // Collect a bounded subset for rendering — never pull the full Dataset.
    val localData = dailyRevenue
      .orderBy($"order_date")
      .limit(10_000)
      .collect()
      .map { r =>
        Map(
          "Date"         -> r.order_date.toString,
          "Net Revenue"  -> r.net_revenue,
          "Gross Revenue" -> r.gross_revenue,
          "Returns"      -> r.returns_total,
          "Discounts"    -> r.discounts_total,
          "Orders"       -> r.order_count
        )
      }

    Vegas("Daily Net Revenue — Datathon 2026", width = 800, height = 400)
      .withData(localData)
      .encodeX(
        field = "Date",
        dataType = Temporal,
        axis = Axis(axisWidth = 1.5, grid = true)
      )
      .encodeY(
        field = "Net Revenue",
        dataType = Quantitative,
        scale = Scale(zero = false),
        axis = Axis(title = "Net Revenue (VND)")
      )
      .encodeColor(field = "series", dataType = Nominal, legend = Legend(orient = "bottom"))
      .mark(Line)
      .configMark(Interpolate = "monotone")
  }

  // ────────────────────────────────────────────────────────
  // 2.  Overlay chart: Gross vs Net Revenue
  // ────────────────────────────────────────────────────────

  /**
   * Overlay chart comparing gross revenue, net revenue, and returns
   * on the same time axis for visual reconciliation.
   */
  def visualizeRevenueComparison(
    dailyRevenue: Dataset[DailyNetRevenue]
  ): vegas.spec.Spec.ExtendedUnitSpec = {
    import dailyRevenue.sparkSession.implicits._

    val localData = dailyRevenue
      .orderBy($"order_date")
      .limit(10_000)
      .collect()
      .flatMap { r =>
        Seq(
          Map("Date" -> r.order_date.toString, "Amount" -> r.gross_revenue,  "Series" -> "Gross Revenue"),
          Map("Date" -> r.order_date.toString, "Amount" -> r.net_revenue,    "Series" -> "Net Revenue"),
          Map("Date" -> r.order_date.toString, "Amount" -> r.discounts_total, "Series" -> "Discounts"),
          Map("Date" -> r.order_date.toString, "Amount" -> r.returns_total,  "Series" -> "Returns")
        )
      }

    Vegas("Revenue Breakdown — Datathon 2026", width = 800, height = 420)
      .withData(localData)
      .encodeX("Date", Temporal)
      .encodeY("Amount", Quantitative, scale = Scale(zero = false))
      .encodeColor(
        field = "Series",
        dataType = Nominal,
        scale = Scale(
          range = Seq("#1f77b4", "#2ca02c", "#ff7f0e", "#d62728")
        )
      )
      .mark(Line)
      .configMark(Interpolate = "monotone", strokeWidth = 2.0)
  }

  // ────────────────────────────────────────────────────────
  // 3.  CLV histogram
  // ────────────────────────────────────────────────────────

  def visualizeCLVDistribution(
    customerLTV: Dataset[CustomerLTV]
  ): vegas.spec.Spec.ExtendedUnitSpec = {
    import customerLTV.sparkSession.implicits._

    val localData = customerLTV
      .orderBy($"total_net_revenue".desc)
      .limit(10_000)
      .collect()
      .map { r =>
        Map(
          "Customer ID" -> r.customer_id,
          "Total Net Revenue" -> r.total_net_revenue,
          "Total Orders" -> r.total_orders,
          "Lifespan (days)" -> java.lang.Long.valueOf(r.customer_lifespan_days)
        )
      }

    Vegas("Customer Lifetime Value Distribution", width = 700, height = 400)
      .withData(localData)
      .encodeX(field = "Total Net Revenue", dataType = Quantitative, bin = Bin(maxbins = 50))
      .encodeY(field = null, dataType = Quantitative, aggregate = AggOps.Count)
      .mark(Bar)
  }

  // ────────────────────────────────────────────────────────
  // 4.  Render helpers for notebook environments
  // ────────────────────────────────────────────────────────

  /** Returns self‑contained HTML suitable for any notebook. */
  def toHTML(spec: vegas.spec.Spec.ExtendedUnitSpec): String =
    HTMLRenderer(spec).frameHTML()

  /** Returns a full HTML page (standalone). */
  def toPageHTML(spec: vegas.spec.Spec.ExtendedUnitSpec): String =
    HTMLRenderer(spec).pageHTML()

  /** Returns the raw Vega‑Lite JSON spec string. */
  def toJSON(spec: vegas.spec.Spec.ExtendedUnitSpec): String =
    HTMLRenderer(spec).vegaLiteSpec().toString
}
