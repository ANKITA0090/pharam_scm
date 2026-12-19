# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver & Gold (planning model)
# MAGIC **Silver**: conformed copies of the bronze tables + medicines enriched with openFDA history.
# MAGIC
# MAGIC **Gold**
# MAGIC | Table | Grain | Purpose |
# MAGIC |---|---|---|
# MAGIC | `gold_receipt_performance` | goods receipt | actual vs quoted lead time, on-time, fill, QC result, lot freshness, price paid |
# MAGIC | `gold_supplier_scorecard` | supplier | on-time, lead time avg/P90/std, quoted-vs-actual gap, trend, rejects, freshness, price trend |
# MAGIC | `gold_supplier_ingredient_leadtime` | supplier x ingredient | quoted vs actual (avg, P90) lead time - used by planning |
# MAGIC | `gold_rm_coverage_weekly` | ingredient x week | usable stock vs planned need -> weeks of cover |
# MAGIC | `gold_fg_features` | medicine x DC x week | model features (as-of, no future data) + `stockout_next_4w` label |
# MAGIC | `gold_expiry_risk` | lot (latest) | raw-material and finished lots likely to expire before use, value at risk |

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

# MAGIC %md ## Silver

# COMMAND ----------

for t in ["facility", "ingredient", "recipe", "supplier", "approved_supplier_list", "supplier_price_history",
          "disruption_events", "purchase_order", "po_line", "goods_receipt", "rm_lot", "rm_inventory_weekly",
          "production_batch", "batch_consumption", "fg_lot", "fg_inventory_weekly", "demand_weekly", "quality_events"]:
    spark.sql(f"CREATE OR REPLACE TABLE silver_{t} AS SELECT DISTINCT * FROM bronze_{t}")

spark.sql("""
CREATE OR REPLACE TABLE silver_medicine AS
WITH sh AS (
  SELECT m.medicine_id, COUNT(s.generic_name_lc) AS fda_shortage_records
  FROM bronze_medicine m
  LEFT JOIN silver_fda_shortages s ON s.generic_name_lc LIKE concat('%', lower(m.api_name), '%')
  GROUP BY m.medicine_id
), rc AS (
  SELECT m.medicine_id, COUNT(r.recall_number) AS fda_recall_records
  FROM bronze_medicine m
  LEFT JOIN silver_fda_recalls r ON r.search_text_lc LIKE concat('%', lower(m.api_name), '%')
  GROUP BY m.medicine_id
)
SELECT m.*, sh.fda_shortage_records, rc.fda_recall_records
FROM bronze_medicine m JOIN sh USING (medicine_id) JOIN rc USING (medicine_id)
""")

# primary supplier of each purchased recipe component
spark.sql("""
CREATE OR REPLACE TABLE silver_recipe_supply AS
SELECT r.medicine_id, r.ingredient_id, r.component_role, r.qty_per_batch, r.qty_uom, r.batch_size_packs,
       i.ingredient_name, i.ingredient_type, a.supplier_id AS primary_supplier_id, a.is_single_source,
       a.quoted_lead_time_days, s.country AS supplier_country
FROM silver_recipe r
JOIN silver_ingredient i USING (ingredient_id)
JOIN silver_approved_supplier_list a ON a.ingredient_id = r.ingredient_id AND a.is_primary
JOIN silver_supplier s ON s.supplier_id = a.supplier_id
WHERE NOT i.sourced_in_house
""")

# COMMAND ----------

# MAGIC %md ## Gold: receipt performance, supplier scorecard, lead times

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold_receipt_performance AS
SELECT g.receipt_id, g.po_id, g.supplier_id, g.ingredient_id, i.ingredient_name, i.ingredient_type,
       po.order_date, po.promised_delivery_date, po.ship_date, g.receipt_date, g.release_date, po.transport_mode,
       l.qty_ordered, g.qty_received, g.qty_accepted, g.qty_rejected, g.qty_uom,
       l.unit_price_usd, l.price_uom, l.line_value_usd,
       a.quoted_lead_time_days,
       datediff(g.release_date, po.order_date)          AS actual_lead_time_days,   -- order -> usable (after QC)
       datediff(g.receipt_date, po.order_date)          AS actual_delivery_days,    -- order -> dock
       datediff(po.promised_delivery_date, po.order_date) AS quoted_delivery_days,
       g.delay_days, g.delay_reason,
       CASE WHEN g.delay_days <= 2 THEN 1 ELSE 0 END    AS on_time_flag,
       g.qty_received / NULLIF(l.qty_ordered, 0)        AS fill_rate,
       CASE WHEN g.quality_result = 'rejected' THEN 1 ELSE 0 END AS rejected_flag,
       g.remaining_shelf_life_pct
FROM silver_goods_receipt g
JOIN silver_purchase_order po USING (po_id)
JOIN silver_po_line l ON l.po_id = g.po_id AND l.line_no = g.line_no
JOIN silver_ingredient i ON i.ingredient_id = g.ingredient_id
LEFT JOIN silver_approved_supplier_list a ON a.supplier_id = g.supplier_id AND a.ingredient_id = g.ingredient_id
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_supplier_ingredient_leadtime AS
SELECT a.supplier_id, a.ingredient_id, a.is_primary, a.transport_mode, a.order_processing_days, a.transit_days,
       a.customs_days, a.qc_release_days, a.quoted_lead_time_days, a.current_price_usd, a.price_uom, a.moq_qty,
       a.order_multiple_qty, a.qty_uom,
       COUNT(p.receipt_id)                         AS receipts,
       AVG(p.actual_lead_time_days)                AS avg_actual_lead_time_days,
       PERCENTILE(p.actual_lead_time_days, 0.9)    AS p90_actual_lead_time_days,
       STDDEV(p.actual_lead_time_days)             AS std_actual_lead_time_days,
       -- planning lead time: P90 actual when we have history, else quoted
       COALESCE(GREATEST(PERCENTILE(p.actual_lead_time_days, 0.9), a.quoted_lead_time_days), a.quoted_lead_time_days) AS planning_lead_time_days
FROM silver_approved_supplier_list a
LEFT JOIN gold_receipt_performance p ON p.supplier_id = a.supplier_id AND p.ingredient_id = a.ingredient_id
GROUP BY ALL
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_supplier_scorecard AS
WITH asof AS (SELECT date_add(MAX(week_start), 6) AS as_of FROM silver_rm_inventory_weekly),
perf AS (
  SELECT p.supplier_id,
         COUNT(*)                                       AS receipts,
         AVG(on_time_flag)                              AS on_time_rate,
         AVG(GREATEST(delay_days, 0))                   AS avg_delay_days,
         AVG(actual_lead_time_days)                     AS avg_actual_lead_time_days,
         PERCENTILE(actual_lead_time_days, 0.9)         AS p90_actual_lead_time_days,
         STDDEV(actual_lead_time_days)                  AS std_actual_lead_time_days,
         AVG(actual_delivery_days - quoted_delivery_days) AS lead_time_gap_days,
         AVG(CASE WHEN receipt_date > date_sub(asof.as_of, 91) THEN actual_lead_time_days END)
           - AVG(actual_lead_time_days)                 AS lead_time_trend_13w_days,
         AVG(fill_rate)                                 AS fill_rate,
         AVG(rejected_flag)                             AS reject_rate,
         AVG(remaining_shelf_life_pct)                  AS avg_remaining_shelf_life_pct,
         SUM(line_value_usd)                            AS spend_usd
  FROM gold_receipt_performance p CROSS JOIN asof GROUP BY p.supplier_id
), price AS (
  SELECT h.supplier_id,
         AVG(cur.unit_price_usd / NULLIF(old.unit_price_usd, 0) - 1) AS price_change_12m_pct
  FROM (SELECT DISTINCT supplier_id, ingredient_id FROM silver_supplier_price_history) h
  CROSS JOIN asof
  JOIN silver_supplier_price_history cur ON cur.supplier_id = h.supplier_id AND cur.ingredient_id = h.ingredient_id
       AND asof.as_of BETWEEN cur.valid_from AND cur.valid_to
  JOIN silver_supplier_price_history old ON old.supplier_id = h.supplier_id AND old.ingredient_id = h.ingredient_id
       AND date_sub(asof.as_of, 365) BETWEEN old.valid_from AND old.valid_to
  GROUP BY h.supplier_id
), conc AS (
  SELECT supplier_id, COUNT(*) AS ingredients_supplied,
         SUM(CASE WHEN is_single_source THEN 1 ELSE 0 END) AS single_source_ingredients,
         SUM(CASE WHEN is_primary THEN 1 ELSE 0 END) AS primary_for_ingredients
  FROM silver_approved_supplier_list GROUP BY supplier_id
), openpo AS (
  SELECT supplier_id, COUNT(*) AS open_pos FROM silver_purchase_order WHERE po_status = 'open' GROUP BY supplier_id
), act AS (
  SELECT s.supplier_id, COUNT(e.event_id) AS active_disruptions, MAX(e.event_type) AS active_disruption_type
  FROM silver_supplier s CROSS JOIN asof
  JOIN silver_disruption_events e
    ON (e.supplier_id = s.supplier_id OR (e.scope = 'country' AND e.country = s.country))
   AND asof.as_of BETWEEN e.start_date AND e.end_date
  GROUP BY s.supplier_id
)
SELECT s.supplier_id, s.supplier_name, s.supplier_category, s.country, s.city, s.latitude, s.longitude,
       s.distance_to_plant_km, s.supplier_tier, s.certification, s.country_risk,
       COALESCE(p.receipts, 0) AS receipts, p.on_time_rate, p.avg_delay_days, p.avg_actual_lead_time_days,
       p.p90_actual_lead_time_days, p.std_actual_lead_time_days, p.lead_time_gap_days, p.lead_time_trend_13w_days,
       p.fill_rate, p.reject_rate, p.avg_remaining_shelf_life_pct, p.spend_usd, pr.price_change_12m_pct,
       c.ingredients_supplied, c.single_source_ingredients, c.primary_for_ingredients,
       COALESCE(o.open_pos, 0) AS open_pos, COALESCE(act.active_disruptions, 0) AS active_disruptions,
       act.active_disruption_type
FROM silver_supplier s
LEFT JOIN perf p USING (supplier_id)
LEFT JOIN price pr USING (supplier_id)
LEFT JOIN conc c USING (supplier_id)
LEFT JOIN openpo o USING (supplier_id)
LEFT JOIN act USING (supplier_id)
""")

# COMMAND ----------

# MAGIC %md ## Gold: raw-material coverage (ingredient x week)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold_rm_coverage_weekly AS
SELECT w.*, i.ingredient_name, i.ingredient_type,
       w.usable_qty / NULLIF(w.planned_weekly_need_qty, 0)                         AS usable_cover_weeks,
       (w.usable_qty + w.quarantine_qty + w.open_po_qty) / NULLIF(w.planned_weekly_need_qty, 0) AS position_cover_weeks
FROM silver_rm_inventory_weekly w JOIN silver_ingredient i USING (ingredient_id)
""")

# COMMAND ----------

# MAGIC %md ## Gold: model features (medicine x DC x week)
# MAGIC Everything is **as-of the week** (only past/present data) to avoid leakage. Label = stockout in the next 4 weeks.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold_fg_features AS
WITH dc AS (
  SELECT f.*,
         AVG(demand_packs) OVER w4  AS avg_demand_4w,
         AVG(demand_packs) OVER w12 AS avg_demand_12w,
         SUM(CAST(stockout_flag AS INT)) OVER w12 AS stockouts_last_12w,
         MAX(CAST(stockout_flag AS INT)) OVER (PARTITION BY medicine_id, facility_id ORDER BY week_start
                                               ROWS BETWEEN 1 FOLLOWING AND 4 FOLLOWING) AS _future_stockout,
         COUNT(*) OVER (PARTITION BY medicine_id, facility_id ORDER BY week_start
                        ROWS BETWEEN 1 FOLLOWING AND 4 FOLLOWING) AS _future_weeks
  FROM silver_fg_inventory_weekly f
  WHERE facility_id <> 'PLANT_NJ'
  WINDOW w4  AS (PARTITION BY medicine_id, facility_id ORDER BY week_start ROWS BETWEEN 3 PRECEDING AND CURRENT ROW),
         w12 AS (PARTITION BY medicine_id, facility_id ORDER BY week_start ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
), net AS (
  SELECT medicine_id, week_start,
         SUM(usable_packs) AS network_dc_usable_packs,
         AVG(SUM(demand_packs)) OVER (PARTITION BY medicine_id ORDER BY week_start ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS network_avg_demand_4w
  FROM silver_fg_inventory_weekly WHERE facility_id <> 'PLANT_NJ' GROUP BY medicine_id, week_start
), plant AS (
  SELECT medicine_id, week_start, usable_packs AS plant_usable_packs, expired_packs AS plant_expired_packs
  FROM silver_fg_inventory_weekly WHERE facility_id = 'PLANT_NJ'
), rm AS (
  SELECT rs.medicine_id, c.week_start,
         MIN(c.usable_cover_weeks)                                         AS rm_min_cover_weeks,
         MIN_BY(rs.ingredient_name, c.usable_cover_weeks)                 AS rm_constraining_ingredient,
         MAX(CASE WHEN rs.component_role = 'active' THEN c.usable_cover_weeks END) AS api_cover_weeks,
         SUM(c.expiring_30d_qty) / NULLIF(SUM(c.usable_qty), 0)            AS rm_expiring_30d_share
  FROM silver_recipe_supply rs
  JOIN gold_rm_coverage_weekly c ON c.ingredient_id = rs.ingredient_id
  GROUP BY rs.medicine_id, c.week_start
), batches AS (
  SELECT w.medicine_id, w.week_start,
         SUM(CASE WHEN b.batch_status = 'delayed_material_shortage' THEN 1 ELSE 0 END) AS delayed_batches_4w,
         SUM(CASE WHEN b.batch_status <> 'delayed_material_shortage' THEN 1 ELSE 0 END) AS completed_batches_4w
  FROM (SELECT DISTINCT medicine_id, week_start FROM silver_fg_inventory_weekly) w
  LEFT JOIN silver_production_batch b
    ON b.medicine_id = w.medicine_id AND b.planned_start_date > date_sub(w.week_start, 28) AND b.planned_start_date <= date_add(w.week_start, 6)
  GROUP BY w.medicine_id, w.week_start
), sup_asof AS (   -- primary API supplier performance over the previous 26 weeks only
  SELECT rs.medicine_id, w.week_start,
         AVG(p.on_time_flag)        AS api_supplier_on_time_26w,
         AVG(GREATEST(p.delay_days, 0)) AS api_supplier_avg_delay_26w,
         AVG(p.rejected_flag)       AS api_supplier_reject_26w
  FROM silver_recipe_supply rs
  CROSS JOIN (SELECT DISTINCT week_start FROM silver_fg_inventory_weekly) w
  LEFT JOIN gold_receipt_performance p
    ON p.supplier_id = rs.primary_supplier_id AND p.receipt_date < w.week_start AND p.receipt_date >= date_sub(w.week_start, 182)
  WHERE rs.component_role = 'active'
  GROUP BY rs.medicine_id, w.week_start
), disr AS (
  SELECT rs.medicine_id, w.week_start,
         MAX(CASE WHEN e.event_id IS NOT NULL AND rs.component_role = 'active' THEN 1 ELSE 0 END) AS api_supplier_disrupted,
         MAX(CASE WHEN e.event_id IS NOT NULL THEN 1 ELSE 0 END)                                  AS any_component_supplier_disrupted,
         MAX(COALESCE(e.capacity_reduction, 0))                                                   AS max_disruption_capacity_reduction
  FROM silver_recipe_supply rs
  CROSS JOIN (SELECT DISTINCT week_start FROM silver_fg_inventory_weekly) w
  LEFT JOIN silver_disruption_events e
    ON (e.supplier_id = rs.primary_supplier_id OR (e.scope = 'country' AND e.country = rs.supplier_country))
   AND w.week_start BETWEEN e.start_date AND e.end_date
  GROUP BY rs.medicine_id, w.week_start
), api AS (
  SELECT medicine_id, MAX(CAST(is_single_source AS INT)) AS single_source_api, MAX(quoted_lead_time_days) AS api_quoted_lead_time_days
  FROM silver_recipe_supply WHERE component_role = 'active' GROUP BY medicine_id
)
SELECT dc.week_start, dc.medicine_id, dc.facility_id,
       m.therapeutic_class, m.dosage_form, m.cold_chain, m.essential_medicine, m.slow_mover, m.shelf_life_months,
       m.selling_price_usd_per_pack, weekofyear(dc.week_start) AS week_of_year,
       dc.on_hand_packs, dc.usable_packs, dc.expiring_30d_packs, dc.demand_packs, dc.unmet_packs, dc.stockout_flag,
       dc.avg_demand_4w, dc.avg_demand_12w,
       dc.avg_demand_4w / NULLIF(dc.avg_demand_12w, 0)          AS demand_trend_ratio,
       dc.usable_packs / NULLIF(dc.avg_demand_4w / 7, 0)        AS days_of_supply,
       dc.stockouts_last_12w,
       net.network_dc_usable_packs, p.plant_usable_packs,
       (net.network_dc_usable_packs + p.plant_usable_packs) / NULLIF(net.network_avg_demand_4w, 0) AS network_cover_weeks,
       p.plant_usable_packs / NULLIF(net.network_avg_demand_4w, 0)                                  AS plant_cover_weeks,
       rm.rm_min_cover_weeks, rm.rm_constraining_ingredient, rm.api_cover_weeks, rm.rm_expiring_30d_share,
       COALESCE(b.delayed_batches_4w, 0) AS delayed_batches_4w, COALESCE(b.completed_batches_4w, 0) AS completed_batches_4w,
       sa.api_supplier_on_time_26w, sa.api_supplier_avg_delay_26w, sa.api_supplier_reject_26w,
       COALESCE(d.api_supplier_disrupted, 0) AS api_supplier_disrupted,
       COALESCE(d.any_component_supplier_disrupted, 0) AS any_component_supplier_disrupted,
       COALESCE(d.max_disruption_capacity_reduction, 0) AS max_disruption_capacity_reduction,
       api.single_source_api, api.api_quoted_lead_time_days,
       COALESCE(m.fda_shortage_records, 0) AS fda_shortage_records,
       COALESCE(m.fda_recall_records, 0) AS fda_recall_records,
       CASE WHEN dc._future_weeks = 4 THEN dc._future_stockout END AS stockout_next_4w
FROM dc
JOIN silver_medicine m USING (medicine_id)
JOIN net ON net.medicine_id = dc.medicine_id AND net.week_start = dc.week_start
LEFT JOIN plant p ON p.medicine_id = dc.medicine_id AND p.week_start = dc.week_start
LEFT JOIN rm ON rm.medicine_id = dc.medicine_id AND rm.week_start = dc.week_start
LEFT JOIN batches b ON b.medicine_id = dc.medicine_id AND b.week_start = dc.week_start
LEFT JOIN sup_asof sa ON sa.medicine_id = dc.medicine_id AND sa.week_start = dc.week_start
LEFT JOIN disr d ON d.medicine_id = dc.medicine_id AND d.week_start = dc.week_start
LEFT JOIN api ON api.medicine_id = dc.medicine_id
""")

# COMMAND ----------

# MAGIC %md ## Gold: expiry risk (latest snapshot)
# MAGIC A lot is **at risk** if, consuming first-expiry-first-out at the current rate, it will not be used up before it
# MAGIC expires (raw materials: before retest/expiry; finished goods: before expiry minus 30 days sellable window).

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold_expiry_risk AS
WITH asof AS (SELECT date_add(MAX(week_start), 6) AS as_of FROM silver_rm_inventory_weekly),
need AS (SELECT ingredient_id, planned_weekly_need_qty / 7.0 AS daily_need
         FROM silver_rm_inventory_weekly WHERE week_start = (SELECT MAX(week_start) FROM silver_rm_inventory_weekly)),
rm AS (
  SELECT 'raw_material' AS stock_type, l.rm_lot_id AS lot_id, l.ingredient_id AS item_id, i.ingredient_name AS item_name,
         'PLANT_NJ' AS facility_id, l.supplier_id, l.status AS lot_status, l.qty_remaining AS qty, l.qty_uom,
         COALESCE(l.expiry_date, l.retest_date) AS limit_date, l.dating_type, l.unit_cost_usd AS unit_value_usd,
         n.daily_need AS daily_use,
         SUM(l.qty_remaining) OVER (PARTITION BY l.ingredient_id ORDER BY COALESCE(l.expiry_date, l.retest_date), l.rm_lot_id
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS qty_ahead
  FROM silver_rm_lot l JOIN silver_ingredient i USING (ingredient_id) LEFT JOIN need n USING (ingredient_id)
  WHERE l.status IN ('released', 'quarantine') AND l.qty_remaining > 0 AND l.dating_type <> 'none'
), fgd AS (
  SELECT medicine_id, facility_id, AVG(demand_packs) / 7.0 AS daily_use
  FROM silver_fg_inventory_weekly WHERE week_start > date_sub((SELECT MAX(week_start) FROM silver_fg_inventory_weekly), 56)
  GROUP BY medicine_id, facility_id
), fg AS (
  SELECT 'finished_good' AS stock_type, f.fg_lot_id AS lot_id, f.medicine_id AS item_id, m.medicine_name AS item_name,
         f.facility_id, NULL AS supplier_id, f.lot_status, f.qty_on_hand AS qty, f.qty_uom,
         date_sub(f.expiry_date, 30) AS limit_date, 'expiry' AS dating_type, m.selling_price_usd_per_pack AS unit_value_usd,
         d.daily_use,
         SUM(f.qty_on_hand) OVER (PARTITION BY f.medicine_id, f.facility_id ORDER BY f.expiry_date, f.fg_lot_id
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS qty_ahead
  FROM silver_fg_lot f JOIN silver_medicine m USING (medicine_id)
  LEFT JOIN fgd d ON d.medicine_id = f.medicine_id AND d.facility_id = f.facility_id
  WHERE f.qty_on_hand > 0
), lots AS (SELECT * FROM rm UNION ALL SELECT * FROM fg)
SELECT l.*, datediff(l.limit_date, a.as_of) AS days_to_limit,
       GREATEST(0, LEAST(l.qty, COALESCE(l.daily_use, 0) * GREATEST(datediff(l.limit_date, a.as_of), 0) - COALESCE(l.qty_ahead, 0))) AS qty_used_before_limit,
       l.qty - GREATEST(0, LEAST(l.qty, COALESCE(l.daily_use, 0) * GREATEST(datediff(l.limit_date, a.as_of), 0) - COALESCE(l.qty_ahead, 0))) AS qty_at_risk,
       (l.qty - GREATEST(0, LEAST(l.qty, COALESCE(l.daily_use, 0) * GREATEST(datediff(l.limit_date, a.as_of), 0) - COALESCE(l.qty_ahead, 0)))) * l.unit_value_usd AS value_at_risk_usd
FROM lots l CROSS JOIN asof a
WHERE datediff(l.limit_date, a.as_of) <= 180
""")

for t in ["silver_medicine", "gold_receipt_performance", "gold_supplier_scorecard", "gold_supplier_ingredient_leadtime",
          "gold_rm_coverage_weekly", "gold_fg_features", "gold_expiry_risk"]:
    print(f"{t:36s} {spark.table(t).count():>8,}")
display(spark.sql("SELECT AVG(stockout_next_4w) AS label_rate, COUNT(*) AS labeled FROM gold_fg_features WHERE stockout_next_4w IS NOT NULL"))
