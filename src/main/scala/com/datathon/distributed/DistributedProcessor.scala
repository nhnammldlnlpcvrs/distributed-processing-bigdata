package com.datathon.distributed

import org.apache.spark.sql._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * Distributed ETL pipeline computing Customer Lifetime Value (CLV) and
 * Daily Net Revenue from 15 e‑commerce CSVs.
 *
 * Join strategy:
 *   Broadcast:  Geography, Promotions, WebTraffic, Sales, Categories
 *   Sort‑Merge: Orders ⋈ OrderItems, Orders ⋈ Customers (large tables)
 *   AQE skew‑join: enabled for hot customer / product keys.
 *
 * Business rules:
 *   - net_revenue = (quantity * unit_price) - discount_amount - refund_amount
 *   - Exclude rows where cogs >= price (unprofitable items)
 *   - Running total of sales per customer via Window function
 *
 * Usage:
 *   sbt "run data/raw data/output"
 *   spark-submit --class com.datathon.distributed.DistributedProcessor \
 *     target/scala-2.12/distributed-processing-bigdata-assembly-1.0.0.jar
 */
object DistributedProcessor {

  // ────────────────────────────────────────────────────────
  // 1.  SparkSession factory
  // ────────────────────────────────────────────────────────

  def createSparkSession(): SparkSession =
    SparkSession.builder()
      .appName("DistributedProcessor-Datathon2026")
      .config("spark.sql.adaptive.enabled",                        true)
      .config("spark.sql.adaptive.coalescePartitions.enabled",     true)
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes",   "128MB")
      .config("spark.sql.adaptive.skewJoin.enabled",               true)
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
      .config("spark.sql.autoBroadcastJoinThreshold",              50L * 1024 * 1024)
      .config("spark.sql.join.preferSortMergeJoin",                true)
      .config("spark.sql.shuffle.partitions",                      200)
      .config("spark.serializer",                                  "org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.shuffle.compress",                        true)
      .config("spark.sql.extensions",
              "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog",
              "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()

  // ────────────────────────────────────────────────────────
  // 2.  Typed CSV ingestion
  // ────────────────────────────────────────────────────────

  def readCSV[T: Encoder](spark: SparkSession, path: String): Dataset[T] =
    spark.read
      .option("header",          true)
      .option("inferSchema",     true)
      .option("dateFormat",      "yyyy-MM-dd")
      .option("nullValue",       "")
      .option("mode",            "PERMISSIVE")
      .csv(path)
      .as[T]

  // ────────────────────────────────────────────────────────
  // 3.  Core enrichment: line‑level net revenue
  // ────────────────────────────────────────────────────────

  /**
   * Joins order_items → orders → products → returns → promotions.
   * The result is cached because both CLV and Daily Revenue consume it.
   */
  def buildEnrichedLineItems(
    spark:      SparkSession,
    orders:     Dataset[Order],
    orderItems: Dataset[OrderItem],
    products:   Dataset[Product],
    returns:    Dataset[Return],
    promotions: Dataset[Promotion]
  ): Dataset[Row] = {
    import spark.implicits._

    // ----- Sort‑Merge Join: order_items ⋈ orders (both large) -----
    val oiRepartitioned = orderItems.repartition($"order_id")
    val oRepartitioned  = orders.repartition($"order_id")

    val itemsWithOrders = oiRepartitioned
      .join(oRepartitioned, Seq("order_id"), "inner")

    // ----- Join with Products (medium; AQE decides broadcast vs SMJ) -----
    val withProducts = itemsWithOrders
      .join(products, Seq("product_id"), "inner")

    // ----- Filter unprofitable items early -----
    val profitable = withProducts
      .where($"cogs" < $"price")

    // ----- LEFT JOIN Returns on (order_id, product_id) -----
    val returnsRenamed = returns
      .withColumnRenamed("return_date",   "ret_date")
      .withColumnRenamed("return_reason", "ret_reason")

    val withReturns = profitable
      .join(returnsRenamed, Seq("order_id", "product_id"), "left_outer")

    // ----- Broadcast Join: promotions via promo_id -----
    val promo1 = promotions.as("p1")
      .select(
        $"p1.promo_id".as("pid1"),
        $"p1.promo_name".as("promo1_name"),
        $"p1.promo_type".as("promo1_type"),
        $"p1.discount_value".as("promo1_discount_value"),
        $"p1.start_date".as("promo1_start"),
        $"p1.end_date".as("promo1_end")
      )

    val withPromo1 = withReturns
      .join(broadcast(promo1), $"promo_id" === $"pid1", "left_outer")
      .drop("pid1")

    // ----- Compute net revenue -----
    withPromo1
      .withColumn("gross_revenue", $"quantity" * $"unit_price")
      .withColumn(
        "net_revenue",
        $"quantity" * $"unit_price" -
          coalesce($"discount_amount", lit(0.0)) -
          coalesce($"refund_amount",   lit(0.0))
      )
      .withColumn(
        "effective_quantity",
        $"quantity" - coalesce($"return_quantity", lit(0))
      )
      .cache()
  }

  // ────────────────────────────────────────────────────────
  // 4.  Daily Net Revenue (aggregated)
  // ────────────────────────────────────────────────────────

  def computeDailyNetRevenue(
    spark:    SparkSession,
    enriched: Dataset[Row]
  ): Dataset[DailyNetRevenue] = {
    import spark.implicits._

    enriched
      .groupBy($"order_date")
      .agg(
        sum("gross_revenue")                            .as("gross_revenue"),
        sum(coalesce($"discount_amount", lit(0.0)))     .as("discounts_total"),
        sum(coalesce($"refund_amount",   lit(0.0)))     .as("returns_total"),
        sum("net_revenue")                              .as("net_revenue"),
        countDistinct($"order_id")                      .as("order_count"),
        countDistinct($"customer_id")                   .as("unique_customers")
      )
      .orderBy($"order_date")
      .as[DailyNetRevenue]
  }

  // ────────────────────────────────────────────────────────
  // 5.  Customer Lifetime Value with running‑total window
  // ────────────────────────────────────────────────────────

  def computeCustomerLTV(
    spark:      SparkSession,
    enriched:   Dataset[Row],
    customers:  Dataset[Customer],
    geography:  Dataset[Geography]
  ): Dataset[CustomerLTV] = {
    import spark.implicits._

    // Rename conflicting columns: customers also has `zip` and `city`
    val custRenamed = customers
      .withColumnRenamed("zip", "customer_zip")

    val withCustomers = enriched
      .join(custRenamed, Seq("customer_id"), "left_outer")

    // Select only needed columns from geography, alias `city` to avoid conflict
    val geoSelect = geography.select(
      $"zip",
      $"city".as("geo_city"),
      $"region",
      $"district"
    )

    val withGeo = withCustomers
      .join(broadcast(geoSelect), Seq("zip"), "left_outer")

    // ── Window: running total of net revenue per customer ──
    val customerWindow = Window
      .partitionBy("customer_id")
      .orderBy("order_date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    val withRunningTotal = withGeo
      .withColumn("running_total_net_revenue",
                   sum("net_revenue").over(customerWindow))
      .withColumn("order_rank",
                   row_number().over(customerWindow))

    // ── Aggregate to one row per customer (CLV) ──────────
    withRunningTotal
      .groupBy($"customer_id", $"city".as("customer_city"),
               $"region", $"age_group", $"acquisition_channel")
      .agg(
        min($"order_date")                                .as("first_purchase"),
        max($"order_date")                                .as("last_purchase"),
        countDistinct($"order_id")                        .as("total_orders"),
        sum($"gross_revenue")                             .as("total_gross_revenue"),
        sum(coalesce($"discount_amount", lit(0.0)))       .as("total_discounts"),
        sum(coalesce($"refund_amount",   lit(0.0)))       .as("total_returns"),
        sum($"net_revenue")                               .as("total_net_revenue"),
        (sum($"net_revenue") / countDistinct($"order_id")) .as("avg_order_value"),
        datediff(max($"order_date"), min($"order_date"))   .as("customer_lifespan_days")
      )
      .orderBy(desc("total_net_revenue"))
      .as[CustomerLTV]
  }

  // ────────────────────────────────────────────────────────
  // 6.  Entry point
  // ────────────────────────────────────────────────────────

  def main(args: Array[String]): Unit = {
    val spark = createSparkSession()
    import spark.implicits._

    val basePath   = args.lift(0).getOrElse("data/raw")
    val outputPath = args.lift(1).getOrElse("data/output")

    // ── 6a.  Ingest all 15 CSVs into typed Datasets ─────

    // Transaction (6)
    val orders     = readCSV[Order](spark,     s"$basePath/Transaction/orders.csv")
    val orderItems = readCSV[OrderItem](spark, s"$basePath/Transaction/order_items.csv")
    val payments   = readCSV[Payment](spark,   s"$basePath/Transaction/payments.csv")
    val returns    = readCSV[Return](spark,    s"$basePath/Transaction/returns.csv")
    val reviews    = readCSV[Review](spark,    s"$basePath/Transaction/reviews.csv")
    val shipments  = readCSV[Shipment](spark,  s"$basePath/Transaction/shipments.csv")

    // Master (4)
    val customers  = readCSV[Customer](spark,  s"$basePath/Master/customers.csv")
    val geography  = readCSV[Geography](spark, s"$basePath/Master/geography.csv")
    val products   = readCSV[Product](spark,   s"$basePath/Master/products.csv")
    val promotions = readCSV[Promotion](spark, s"$basePath/Master/promotions.csv")

    // Operational (2)
    val inventory  = readCSV[Inventory](spark,  s"$basePath/Operational/inventory.csv")
    val webTraffic = readCSV[WebTraffic](spark, s"$basePath/Operational/web_traffic.csv")

    // Analytical (1)
    val sales      = readCSV[Sales](spark, s"$basePath/Analytical/sales.csv")

    // Extended (2) — placeholder for future CSVs
    val sellers: Option[Dataset[Seller]] =
      try Some(readCSV[Seller](spark, s"$basePath/Master/sellers.csv"))
      catch { case _: Exception => None } // table not yet populated
    val categories: Option[Dataset[Category]] =
      try Some(readCSV[Category](spark, s"$basePath/Master/categories.csv"))
      catch { case _: Exception => None }

    // ── 6b.  Row counts (lightweight validation) ──────────
    log(s"orders       : ${orders.count()} rows")
    log(s"order_items  : ${orderItems.count()} rows")
    log(s"products     : ${products.count()} rows")
    log(s"customers    : ${customers.count()} rows")
    log(s"returns      : ${returns.count()} rows")
    log(s"promotions   : ${promotions.count()} rows")
    log(s"geography    : ${geography.count()} rows (broadcast candidate)")
    log(s"web_traffic  : ${webTraffic.count()} rows (broadcast candidate)")
    log(s"sales        : ${sales.count()} rows (broadcast candidate)")
    sellers.foreach(ds => log(s"sellers      : ${ds.count()} rows"))
    categories.foreach(ds => log(s"categories   : ${ds.count()} rows (broadcast candidate)"))

    // ── 6c.  Build enriched line‑items ────────────────
    val enriched = buildEnrichedLineItems(
      spark, orders, orderItems, products, returns, promotions
    )

    // ── 6d.  Compute output Datasets ──────────────────
    val dailyRevenue: Dataset[DailyNetRevenue] =
      computeDailyNetRevenue(spark, enriched)

    val customerLTV: Dataset[CustomerLTV] =
      computeCustomerLTV(spark, enriched, customers, geography)

    // ── 6e.  Write to Delta Lake ──────────────────────
    dailyRevenue
      .coalesce(1)
      .write
      .format("delta")
      .mode("overwrite")
      .save(s"$outputPath/daily_net_revenue")

    customerLTV
      .repartition(8)
      .write
      .format("delta")
      .mode("overwrite")
      .save(s"$outputPath/customer_ltv")

    // ── 6f.  Show preview ─────────────────────────────
    log("=== Daily Net Revenue (top 10) ===")
    dailyRevenue.show(10, truncate = false)

    log("=== Customer Lifetime Value (top 20) ===")
    customerLTV.show(20, truncate = false)

    // ── 6g.  Generate Vega‑Lite charts ──────────────────
    log("Generating visualizations ...")
    val revenueChart       = Visualization.visualizeDailyRevenue(dailyRevenue)
    val revenueBreakdown   = Visualization.visualizeRevenueComparison(dailyRevenue)
    val clvHistogram       = Visualization.visualizeCLVDistribution(customerLTV)

    // Write chart HTML to output directory
    import java.io.PrintWriter
    new PrintWriter(s"$outputPath/chart_daily_revenue.html") {
      write(Visualization.toPageHTML(revenueChart)); close()
    }
    new PrintWriter(s"$outputPath/chart_revenue_breakdown.html") {
      write(Visualization.toPageHTML(revenueBreakdown)); close()
    }
    new PrintWriter(s"$outputPath/chart_clv_histogram.html") {
      write(Visualization.toPageHTML(clvHistogram)); close()
    }
    log(s"Charts written to $outputPath/chart_*.html")

    // Clean up
    enriched.unpersist()

    log("Pipeline complete.")
    spark.stop()
  }

  private def log(msg: String): Unit =
    println(s"[DistributedProcessor] $msg")
}
