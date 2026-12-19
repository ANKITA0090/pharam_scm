# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Supplier risk score (0-100, higher = riskier)
# MAGIC Transparent weighted score from `gold_supplier_scorecard`, so planners can see *why* a supplier is risky.
# MAGIC
# MAGIC | Component | Scaling (0-100) | Weight |
# MAGIC |---|---|---|
# MAGIC | Late deliveries | 1 - on-time rate | 20% |
# MAGIC | Lead-time variability | std of actual lead time, 15 days = max | 10% |
# MAGIC | Slower than quoted | avg actual - quoted delivery days, 20 days = max | 10% |
# MAGIC | QC rejects | reject rate, 10% = max | 15% |
# MAGIC | Old lots | remaining shelf life at receipt below 90%, 50% = max | 5% |
# MAGIC | Price increases | 12-month price change, +20% = max | 5% |
# MAGIC | Concentration | single-source ingredients, 3 = max | 10% |
# MAGIC | Country risk | country risk index | 10% |
# MAGIC | Active disruption now | yes/no | 15% |

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE gold_supplier_risk AS
WITH c AS (
  SELECT *,
         100 * (1 - COALESCE(on_time_rate, 1))                                         AS c_late,
         100 * LEAST(COALESCE(std_actual_lead_time_days, 0) / 15.0, 1)                AS c_lt_variability,
         100 * LEAST(GREATEST(COALESCE(lead_time_gap_days, 0), 0) / 20.0, 1)          AS c_slower_than_quoted,
         100 * LEAST(COALESCE(reject_rate, 0) / 0.10, 1)                               AS c_rejects,
         100 * LEAST(GREATEST(90 - COALESCE(avg_remaining_shelf_life_pct, 90), 0) / 50.0, 1) AS c_old_lots,
         100 * LEAST(GREATEST(COALESCE(price_change_12m_pct, 0), 0) / 0.20, 1)         AS c_price,
         100 * LEAST(COALESCE(single_source_ingredients, 0) / 3.0, 1)                  AS c_concentration,
         100 * country_risk                                                            AS c_country,
         CASE WHEN active_disruptions > 0 THEN 100 ELSE 0 END                           AS c_active
  FROM gold_supplier_scorecard
), s AS (
  SELECT *, ROUND(0.20 * c_late + 0.10 * c_lt_variability + 0.10 * c_slower_than_quoted + 0.15 * c_rejects
                + 0.05 * c_old_lots + 0.05 * c_price + 0.10 * c_concentration + 0.10 * c_country + 0.15 * c_active, 1) AS risk_score
  FROM c
)
SELECT *,
       CASE WHEN risk_score >= 45 THEN 'High' WHEN risk_score >= 25 THEN 'Medium' ELSE 'Low' END AS risk_tier,
       concat_ws(', ',
         CASE WHEN c_active > 0 THEN concat('Current problem: ', replace(active_disruption_type, '_', ' ')) END,
         CASE WHEN c_late >= 30 THEN concat('Only ', CAST(ROUND(100 - c_late) AS INT), '% of deliveries on time') END,
         CASE WHEN c_slower_than_quoted >= 40 THEN concat('Delivers ', CAST(ROUND(lead_time_gap_days) AS INT), ' days later than promised') END,
         CASE WHEN c_rejects >= 50 THEN concat(CAST(ROUND(100 * reject_rate) AS INT), '% of deliveries failed quality checks') END,
         CASE WHEN c_price >= 50 THEN concat('Prices up ', CAST(ROUND(100 * price_change_12m_pct) AS INT), '% in 12 months') END,
         CASE WHEN c_concentration >= 66 THEN concat('Only supplier for ', single_source_ingredients, ' ingredients') END,
         CASE WHEN c_country >= 45 THEN concat('High-risk country (', country, ')') END
       ) AS risk_drivers
FROM s
""")
display(spark.sql("""SELECT supplier_id, supplier_name, supplier_category, country, receipts, risk_score, risk_tier, risk_drivers
                     FROM gold_supplier_risk ORDER BY risk_score DESC LIMIT 15"""))
