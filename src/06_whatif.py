# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Disruption what-if simulator
# MAGIC **"If supplier X goes down for N days, which medicines run short, and how badly?"**
# MAGIC
# MAGIC supplier → ingredients it supplies (approved supplier list) → medicines using them (recipe) → cover from
# MAGIC **usable raw material** (converted to production days) + **usable finished stock** (plant + DCs).
# MAGIC Recovery time = effective outage + planning lead time (P90 actual, incl. QC release). If an alternative approved
# MAGIC supplier exists, the outage is capped at switching to it (its planning lead time + `switch_days`).
# MAGIC Leave `supplier_id` empty to simulate the highest-risk supplier that is primary for at least one API.

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
dbutils.widgets.text("supplier_id", "")
dbutils.widgets.text("outage_days", "45")
dbutils.widgets.text("switch_days", "14")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

supplier_id = dbutils.widgets.get("supplier_id").strip()
if not supplier_id:
    supplier_id = spark.sql("""
        SELECT r.supplier_id FROM gold_supplier_risk r
        JOIN silver_approved_supplier_list a ON a.supplier_id = r.supplier_id AND a.is_primary
        JOIN silver_ingredient i ON i.ingredient_id = a.ingredient_id AND i.ingredient_type = 'API'
        ORDER BY r.risk_score DESC LIMIT 1""").first()[0]
outage_days = int(dbutils.widgets.get("outage_days"))
switch_days = int(dbutils.widgets.get("switch_days"))
print(f"Scenario: {supplier_id} down for {outage_days} days (switch time {switch_days} days)")

# COMMAND ----------

import uuid

scenario_id = str(uuid.uuid4())[:8]
DDL = """(
  scenario_id STRING, run_ts TIMESTAMP, supplier_id STRING, outage_days INT,
  medicine_id STRING, medicine_name STRING, therapeutic_class STRING, essential_medicine BOOLEAN,
  ingredient_name STRING, ingredient_type STRING, has_alternative BOOLEAN, effective_outage_days INT, recovery_days INT,
  rm_cover_days DOUBLE, fg_cover_days DOUBLE, total_cover_days DOUBLE, shortage_days DOUBLE,
  packs_short DOUBLE, revenue_at_risk_usd DOUBLE, impact_level STRING
)"""
exists = spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.gold_whatif_impact")
if not exists or "rm_cover_days" not in spark.table("gold_whatif_impact").columns:
    # first run, or the table still has the pre-planning-model layout: recreate it with the new layout
    spark.sql(f"CREATE OR REPLACE TABLE gold_whatif_impact {DDL}")

impact = spark.sql(f"""
WITH lt AS (SELECT * FROM gold_supplier_ingredient_leadtime),
hit AS (
  SELECT l.ingredient_id, i.ingredient_name, i.ingredient_type, l.planning_lead_time_days AS own_lead,
         MIN(alt.planning_lead_time_days) AS alt_lead, COUNT(alt.supplier_id) > 0 AS has_alternative
  FROM lt l
  JOIN silver_ingredient i USING (ingredient_id)
  LEFT JOIN lt alt ON alt.ingredient_id = l.ingredient_id AND alt.supplier_id <> l.supplier_id
  WHERE l.supplier_id = '{supplier_id}'
  GROUP BY ALL
), latest AS (SELECT MAX(week_start) AS wk FROM silver_fg_inventory_weekly),
rmcov AS (
  SELECT c.ingredient_id, c.usable_qty / NULLIF(c.planned_weekly_need_qty / 7.0, 0) AS rm_cover_days
  FROM gold_rm_coverage_weekly c JOIN latest ON c.week_start = latest.wk
), fgcov AS (
  SELECT f.medicine_id,
         SUM(f.usable_packs) / NULLIF(SUM(CASE WHEN f.facility_id <> 'PLANT_NJ' THEN d.avg_demand END) / 7.0, 0) AS fg_cover_days,
         SUM(CASE WHEN f.facility_id <> 'PLANT_NJ' THEN d.avg_demand END) / 7.0 AS daily_demand
  FROM silver_fg_inventory_weekly f JOIN latest ON f.week_start = latest.wk
  LEFT JOIN (SELECT medicine_id, facility_id, AVG(demand_packs) AS avg_demand FROM silver_fg_inventory_weekly
             WHERE week_start > date_sub((SELECT wk FROM latest), 56) GROUP BY ALL) d
    ON d.medicine_id = f.medicine_id AND d.facility_id = f.facility_id
  GROUP BY f.medicine_id
), meds AS (
  SELECT r.medicine_id, h.*,
         CASE WHEN h.has_alternative THEN LEAST({outage_days}, h.alt_lead + {switch_days}) ELSE {outage_days} END AS effective_outage_days
  FROM silver_recipe r JOIN hit h USING (ingredient_id)
), calc AS (
  SELECT m.*, md.medicine_name, md.therapeutic_class, md.essential_medicine, md.selling_price_usd_per_pack,
         m.effective_outage_days + CASE WHEN m.has_alternative THEN 0 ELSE m.own_lead END AS recovery_days,
         COALESCE(rc.rm_cover_days, 0) AS rm_cover_days, COALESCE(fc.fg_cover_days, 0) AS fg_cover_days, fc.daily_demand
  FROM meds m
  JOIN silver_medicine md USING (medicine_id)
  LEFT JOIN rmcov rc ON rc.ingredient_id = m.ingredient_id
  LEFT JOIN fgcov fc ON fc.medicine_id = m.medicine_id
)
SELECT '{scenario_id}' AS scenario_id, current_timestamp() AS run_ts, '{supplier_id}' AS supplier_id,
       {outage_days} AS outage_days, medicine_id, medicine_name, therapeutic_class, essential_medicine,
       ingredient_name, ingredient_type, has_alternative, CAST(effective_outage_days AS INT) AS effective_outage_days,
       CAST(recovery_days AS INT) AS recovery_days, rm_cover_days, fg_cover_days,
       rm_cover_days + fg_cover_days AS total_cover_days,
       GREATEST(0, recovery_days - (rm_cover_days + fg_cover_days)) AS shortage_days,
       GREATEST(0, recovery_days - (rm_cover_days + fg_cover_days)) * daily_demand AS packs_short,
       GREATEST(0, recovery_days - (rm_cover_days + fg_cover_days)) * daily_demand * selling_price_usd_per_pack AS revenue_at_risk_usd,
       CASE WHEN recovery_days <= rm_cover_days + fg_cover_days THEN 'No shortage'
            WHEN essential_medicine THEN 'Critical - essential medicine short'
            ELSE 'Shortage' END AS impact_level
FROM calc
""")
impact.write.mode("append").saveAsTable("gold_whatif_impact")
display(impact.orderBy("shortage_days", ascending=False))
