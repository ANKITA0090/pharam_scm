# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Stockout early-warning scoring
# MAGIC Scores the latest week: probability that a medicine stocks out at a DC **within the next 4 weeks**.
# MAGIC - Uses the validated, calibrated model registered in Unity Catalog as `stockout_model@champion`
# MAGIC   (trained and gated in `08_model_validation`) and its validated **alert threshold** (model version tag)
# MAGIC - Risk bands: **High** = at or above the alert threshold, **Medium** = at least half of it, **Low** = below
# MAGIC - Fallback if no champion exists yet: train a model here (time-based split) with fixed 0.6 / 0.3 bands
# MAGIC - Writes `gold_stockout_predictions` and `gold_medicine_risk`

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

import mlflow
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score

df = spark.table("gold_fg_features").toPandas()
FEATURES = [
    "days_of_supply", "usable_packs", "expiring_30d_packs", "avg_demand_4w", "avg_demand_12w", "demand_trend_ratio",
    "stockouts_last_12w", "network_cover_weeks", "plant_cover_weeks", "rm_min_cover_weeks", "api_cover_weeks",
    "rm_expiring_30d_share", "delayed_batches_4w", "completed_batches_4w", "api_supplier_on_time_26w",
    "api_supplier_avg_delay_26w", "api_supplier_reject_26w", "api_supplier_disrupted", "any_component_supplier_disrupted",
    "max_disruption_capacity_reduction", "single_source_api", "api_quoted_lead_time_days", "week_of_year",
    "cold_chain", "essential_medicine", "slow_mover", "shelf_life_months", "fda_shortage_records", "fda_recall_records",
]
for c in FEATURES:
    df[c] = pd.to_numeric(df[c].astype(float), errors="coerce").replace([np.inf, -np.inf], np.nan)
df["week_start"] = pd.to_datetime(df["week_start"])

labeled = df[df.stockout_next_4w.notna()].copy()
weeks = np.sort(labeled.week_start.unique())
cutoff = weeks[int(len(weeks) * 0.75)]
train, test = labeled[labeled.week_start < cutoff], labeled[labeled.week_start >= cutoff]
print(f"train {len(train):,} | test {len(test):,} | positive rate {labeled.stockout_next_4w.mean():.1%}")

# COMMAND ----------

MODEL_NAME = f"{CATALOG}.{SCHEMA}.stockout_model"
mlflow.set_registry_uri("databricks-uc")
client = mlflow.MlflowClient()
try:
    mv = client.get_model_version_by_alias(MODEL_NAME, "champion")
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    HIGH = float(mv.tags.get("alert_threshold", 0.6))
    MEDIUM = HIGH / 2
    model_ref = f"{MODEL_NAME} v{mv.version} (@champion)"
except Exception as e:  # no validated model yet
    print(f"No champion model ({e.__class__.__name__}); training a fallback model")
    with mlflow.start_run(run_name="stockout_hgb_fallback") as run:
        params = dict(max_iter=300, learning_rate=0.06, max_leaf_nodes=31, l2_regularization=1.0, class_weight="balanced")
        model = HistGradientBoostingClassifier(**params, random_state=42)
        model.fit(train[FEATURES], train.stockout_next_4w.astype(int))
        p = model.predict_proba(test[FEATURES])[:, 1]
        mlflow.log_metrics(dict(test_auc=roc_auc_score(test.stockout_next_4w, p),
                                test_pr_auc=average_precision_score(test.stockout_next_4w, p)))
        model.fit(labeled[FEATURES], labeled.stockout_next_4w.astype(int))
    HIGH, MEDIUM = 0.6, 0.3
    model_ref = f"fallback run {run.info.run_id}"
print(f"Scoring with {model_ref}; High >= {HIGH:.3f}, Medium >= {MEDIUM:.3f}")

# COMMAND ----------

# MAGIC %md ## Score the latest week

# COMMAND ----------

latest = df[df.week_start == df.week_start.max()].copy()
latest["stockout_prob"] = model.predict_proba(latest[FEATURES])[:, 1]
latest["risk_band"] = np.where(latest.stockout_prob >= HIGH, "High", np.where(latest.stockout_prob >= MEDIUM, "Medium", "Low"))


def reasons(r):
    out = []
    # Plain business wording: shown as-is on the dashboard. No commas inside a reason (they are joined with ", ").
    if r.api_supplier_disrupted:
        out.append("Active-ingredient supplier has a problem")
    elif r.any_component_supplier_disrupted:
        out.append("An ingredient or packaging supplier has a problem")
    if pd.notna(r.rm_min_cover_weeks) and r.rm_min_cover_weeks < 4:
        out.append(f"Only {r.rm_min_cover_weeks:.1f} weeks of {r.rm_constraining_ingredient} left")
    if r.delayed_batches_4w > 0:
        n = int(r.delayed_batches_4w)
        out.append(f"{n} production batch{'es' if n > 1 else ''} delayed")
    if pd.notna(r.days_of_supply) and r.days_of_supply < 14:
        out.append(f"Only {r.days_of_supply:.0f} days of stock left")
    if pd.notna(r.demand_trend_ratio) and r.demand_trend_ratio > 1.2:
        out.append("Demand rising fast")
    if r.single_source_api:
        out.append("Only one supplier for the active ingredient")
    return ", ".join(out) or "No warning signs"


latest["risk_reasons"] = latest.apply(reasons, axis=1)
latest["model_ref"] = model_ref
latest["alert_threshold"] = HIGH
cols = ["week_start", "medicine_id", "facility_id", "therapeutic_class", "essential_medicine", "usable_packs",
        "days_of_supply", "network_cover_weeks", "rm_min_cover_weeks", "rm_constraining_ingredient", "delayed_batches_4w",
        "api_supplier_disrupted", "stockout_prob", "risk_band", "risk_reasons", "alert_threshold", "model_ref"]
out = latest[cols].replace([np.inf, -np.inf], np.nan)
spark.createDataFrame(out).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_stockout_predictions")

spark.sql("""
CREATE OR REPLACE TABLE gold_medicine_risk AS
SELECT p.medicine_id, m.medicine_name, m.generic_name, m.therapeutic_class, m.dosage_form, m.cold_chain,
       m.essential_medicine, m.fda_shortage_records, m.fda_recall_records,
       MAX(p.stockout_prob)                                  AS max_stockout_prob,
       AVG(p.stockout_prob)                                  AS avg_stockout_prob,
       SUM(CASE WHEN p.risk_band = 'High' THEN 1 ELSE 0 END) AS dcs_high_risk,
       SUM(p.usable_packs)                                   AS network_dc_usable_packs,
       MIN(p.days_of_supply)                                 AS min_days_of_supply,
       MAX(p.network_cover_weeks)                            AS network_cover_weeks,
       MAX(p.rm_min_cover_weeks)                             AS rm_min_cover_weeks,
       MAX(p.rm_constraining_ingredient)                     AS rm_constraining_ingredient,
       MAX_BY(p.risk_reasons, p.stockout_prob)               AS top_reasons,
       CASE WHEN MAX(p.stockout_prob) >= MAX(p.alert_threshold) THEN 'High'
            WHEN MAX(p.stockout_prob) >= MAX(p.alert_threshold) / 2 THEN 'Medium' ELSE 'Low' END AS risk_band
FROM gold_stockout_predictions p JOIN silver_medicine m USING (medicine_id)
GROUP BY ALL
""")
display(spark.sql("SELECT medicine_name, risk_band, max_stockout_prob, dcs_high_risk, top_reasons FROM gold_medicine_risk ORDER BY max_stockout_prob DESC LIMIT 20"))
