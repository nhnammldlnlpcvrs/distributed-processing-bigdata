package com.datathon.distributed

import java.sql.Date

// ──────────────────────────────────────────────────────────
// 15 case classes mapped to actual CSV schemas under data/raw/
// ──────────────────────────────────────────────────────────

// ── Transaction tables (6) ───────────────────────────────

/** orders.csv — core transactional table, ~100K rows */
final case class Order(
  order_id:       Long,
  order_date:     Date,
  customer_id:    Long,
  zip:            Int,
  order_status:   String,
  payment_method: String,
  device_type:    String,
  order_source:   String
)

/** order_items.csv — line‑items with embedded discount & promo refs */
final case class OrderItem(
  order_id:        Long,
  product_id:      Int,
  quantity:        Int,
  unit_price:      Double,
  discount_amount: Double,
  promo_id:        Option[String],
  promo_id_2:      Option[String]
)

/** payments.csv — instalment breakdown per order */
final case class Payment(
  order_id:       Long,
  payment_method: String,
  payment_value:  Double,
  installments:   Int
)

/** returns.csv — refund events referencing order+product */
final case class Return(
  return_id:       String,
  order_id:        Long,
  product_id:      Int,
  return_date:     Date,
  return_reason:   String,
  return_quantity: Int,
  refund_amount:   Double
)

/** reviews.csv — customer reviews per order+product */
final case class Review(
  review_id:    String,
  order_id:     Long,
  product_id:   Int,
  customer_id:  Long,
  review_date:  Date,
  rating:       Int,
  review_title: Option[String]
)

/** shipments.csv — delivery tracking per order */
final case class Shipment(
  order_id:      Long,
  ship_date:     Date,
  delivery_date: Date,
  shipping_fee:  Double
)

// ── Master tables (4) ────────────────────────────────────

/** customers.csv — customer profile with join key `zip` → geography */
final case class Customer(
  customer_id:         Long,
  zip:                 Int,
  city:                String,
  signup_date:         Date,
  gender:              String,
  age_group:           String,
  acquisition_channel: String
)

/** geography.csv — zip‑code reference (broadcast candidate) */
final case class Geography(
  zip:      Int,
  city:     String,
  region:   String,
  district: String
)

/** products.csv — product catalogue with cogs & price */
final case class Product(
  product_id:   Int,
  product_name: String,
  category:     String,
  segment:      String,
  size:         String,
  color:        String,
  price:        Double,
  cogs:         Double
)

/** promotions.csv — campaign metadata (broadcast candidate) */
final case class Promotion(
  promo_id:            String,
  promo_name:          String,
  promo_type:          String,
  discount_value:      Double,
  start_date:          Date,
  end_date:            Date,
  applicable_category: Option[String],
  promo_channel:       Option[String],
  stackable_flag:      Int,
  min_order_value:     Double
)

// ── Operational tables (2) ───────────────────────────────

/** inventory.csv — daily snapshot of stock levels */
final case class Inventory(
  snapshot_date:     Date,
  product_id:        Int,
  stock_on_hand:     Int,
  units_received:    Int,
  units_sold:        Int,
  stockout_days:     Int,
  days_of_supply:    Double,
  fill_rate:         Double,
  stockout_flag:     Int,
  overstock_flag:    Int,
  reorder_flag:      Int,
  sell_through_rate: Double,
  product_name:      String,
  category:          String,
  segment:           String,
  year:              Int,
  month:             Int
)

/** web_traffic.csv — daily session analytics */
final case class WebTraffic(
  date:                    Date,
  sessions:                Long,
  unique_visitors:         Long,
  page_views:              Long,
  bounce_rate:             Double,
  avg_session_duration_sec: Double,
  traffic_source:          String
)

// ── Analytical table (1) ─────────────────────────────────

/** sales.csv — pre‑aggregated daily revenue (used for reconciliation) */
final case class Sales(
  date:    Date,
  revenue: Double,
  cogs:    Double
)

// ── Extended tables for Datathon (2) — expected additions ─

/** sellers.csv — seller dimension (expected addition) */
final case class Seller(
  seller_id:   Long,
  seller_name: String,
  seller_zip:  Option[Int],
  seller_city: Option[String],
  seller_state: Option[String]
)

/** categories.csv — product category taxonomy (expected addition) */
final case class Category(
  category_name:    String,
  category_english: Option[String],
  parent_category:  Option[String],
  is_active:        Boolean
)

// ── Result types ─────────────────────────────────────────

final case class DailyNetRevenue(
  order_date:      Date,
  gross_revenue:   Double,
  discounts_total: Double,
  returns_total:   Double,
  net_revenue:     Double,
  order_count:     Long,
  unique_customers: Long
)

final case class CustomerLTV(
  customer_id:          Long,
  customer_city:        String,
  region:               String,
  age_group:            String,
  acquisition_channel:  String,
  first_purchase:       Date,
  last_purchase:        Date,
  total_orders:         Long,
  total_gross_revenue:  Double,
  total_discounts:      Double,
  total_returns:        Double,
  total_net_revenue:    Double,
  avg_order_value:      Double,
  customer_lifespan_days: Long
)
