# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Stockout model validation
# MAGIC Does the model actually add value, consistently over time, without peeking at the future?
# MAGIC
# MAGIC | Check | How |
# MAGIC |---|---|
# MAGIC | **Walk-forward backtest** | Train on weeks before each 4-week test window, roll forward (about 12 folds). A **4-week purge gap** before each test window, because the label looks 4 weeks ahead |
# MAGIC | **Baselines** | *Naive*: recent stockouts → stockout again · *Planner rule*: low days of supply · *Logistic regression* on the same features |
# MAGIC | **Metrics** | ROC-AUC, PR-AUC, Brier, **precision@20 / recall@20 per week** (the 20 alerts a planner can act on) |
# MAGIC | **New stockouts only** | Rows with no stockout now or in the last 12 weeks: can it warn about *fresh* problems, not just persisting ones? |
# MAGIC | **Threshold** | Alert threshold that catches ≥ 80% of stockouts, from out-of-fold predictions |
# MAGIC | **Calibration** | Predicted probability vs observed rate, 10 bins |
# MAGIC | **Segments** | Therapeutic class, dosage form, cold chain, essential, DC |
# MAGIC | **Early warning lead time** | For each stockout episode: how many weeks ahead was it first flagged? |
# MAGIC | **Explainability** | Permutation importance (PR-AUC) on the latest fold |
# MAGIC | **Gate** | Register `stockout_model` in Unity Catalog (alias `champion`) **only if** it beats every baseline on PR-AUC, precision@20 and new-stockout PR-AUC |

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
dbutils.widgets.text("first_test_week", "52")
dbutils.widgets.text("test_window_weeks", "4")
dbutils.widgets.text("top_k", "20")
dbutils.widgets.text("target_recall", "0.8")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
FIRST_TEST = int(dbutils.widgets.get("first_test_week"))
WINDOW = int(dbutils.widgets.get("test_window_weeks"))
TOP_K = int(dbutils.widgets.get("top_k"))
TARGET_RECALL = float(dbutils.widgets.get("target_recall"))
PURGE = 4  # label horizon in weeks
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

FEATURES = [
    "days_of_supply", "usable_packs", "expiring_30d_packs", "avg_demand_4w", "avg_demand_12w", "demand_trend_ratio",
    "stockouts_last_12w", "network_cover_weeks", "plant_cover_weeks", "rm_min_cover_weeks", "api_cover_weeks",
    "rm_expiring_30d_share", "delayed_batches_4w", "completed_batches_4w", "api_supplier_on_time_26w",
    "api_supplier_avg_delay_26w", "api_supplier_reject_26w", "api_supplier_disrupted", "any_component_supplier_disrupted",
    "max_disruption_capacity_reduction", "single_source_api", "api_quoted_lead_time_days", "week_of_year",
    "cold_chain", "essential_medicine", "slow_mover", "shelf_life_months", "fda_shortage_records", "fda_recall_records",
]
SEGMENTS = ["therapeutic_class", "dosage_form", "cold_chain", "essential_medicine", "facility_id"]

df = spark.table("gold_fg_features").toPandas()
for c in FEATURES:
    df[c] = pd.to_numeric(df[c].astype(float), errors="coerce").replace([np.inf, -np.inf], np.nan)
df["week_start"] = pd.to_datetime(df["week_start"])
df["stockout_now"] = df.stockout_flag.astype(bool).astype(int)
data = df[df.stockout_next_4w.notna()].copy()
data["y"] = data.stockout_next_4w.astype(int)
weeks = np.sort(data.week_start.unique())
data["week_idx"] = data.week_start.map({w: i for i, w in enumerate(weeks)})
data["is_new_risk"] = ((data.stockout_now == 0) & (data.stockouts_last_12w.fillna(0) == 0)).astype(int)
print(f"{len(data):,} labeled rows, {len(weeks)} weeks, positive rate {data.y.mean():.1%}, "
      f"new-risk rows {data.is_new_risk.mean():.0%} (positive rate {data[data.is_new_risk == 1].y.mean():.1%})")

# COMMAND ----------

# MAGIC %md ## Models and baselines

# COMMAND ----------

HGB_PARAMS = dict(max_iter=300, learning_rate=0.06, max_leaf_nodes=31, l2_regularization=1.0, class_weight="balanced", random_state=42)
HGB_CAL_PARAMS = {k: v for k, v in HGB_PARAMS.items() if k != "class_weight"}  # no re-weighting: keeps probabilities honest


def make_calibrated():
    """Gradient boosting + isotonic calibration. The 3 calibration folds are contiguous blocks because the
    training rows are in time order (StratifiedKFold without shuffle)."""
    # Tried ensemble=False: PR-AUC fell to 0.66 and probabilities capped near 0.24 (gate failed), so keep the ensemble.
    # Known limit: the averaged ensemble understates risk above ~0.3 (see calibration table).
    return CalibratedClassifierCV(HistGradientBoostingClassifier(**HGB_CAL_PARAMS), method="isotonic", cv=3)


def ece(y, p, bins=10):
    """Expected calibration error: average |predicted - observed| weighted by bin size."""
    idx = np.clip((np.asarray(p) * bins).astype(int), 0, bins - 1)
    y, p = np.asarray(y), np.asarray(p)
    return float(sum((idx == b).mean() * abs(p[idx == b].mean() - y[idx == b].mean()) for b in range(bins) if (idx == b).any()))


def fit_predict(name, train, test):
    """Returns a score per test row (higher = more likely to stock out) and whether it is a probability."""
    if name == "gradient_boosting":
        m = make_calibrated().fit(train[FEATURES], train.y)
        return m.predict_proba(test[FEATURES])[:, 1], True
    if name == "gradient_boosting_uncalibrated":
        m = HistGradientBoostingClassifier(**HGB_PARAMS).fit(train[FEATURES], train.y)
        return m.predict_proba(test[FEATURES])[:, 1], True
    if name == "logistic_regression":
        m = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                          LogisticRegression(max_iter=2000, class_weight="balanced")).fit(train[FEATURES], train.y)
        return m.predict_proba(test[FEATURES])[:, 1], True
    if name == "baseline_naive_recent_stockouts":
        return (test.stockout_now * 10 + test.stockouts_last_12w.fillna(0)).values.astype(float), False
    if name == "baseline_days_of_supply_rule":
        return (-test.days_of_supply.fillna(999).clip(upper=999)).values.astype(float), False
    raise ValueError(name)


MODELS = ["gradient_boosting", "gradient_boosting_uncalibrated", "logistic_regression",
          "baseline_naive_recent_stockouts", "baseline_days_of_supply_rule"]
BASELINES = ["logistic_regression", "baseline_naive_recent_stockouts", "baseline_days_of_supply_rule"]


def precision_recall_at_k(frame, score_col, k=TOP_K):
    """Per week: take the top-k scored rows; precision = hits/k, recall = hits/all positives that week."""
    p, r = [], []
    for _, g in frame.groupby("week_start"):
        top = g.nlargest(k, score_col)
        hits = top.y.sum()
        p.append(hits / min(k, len(g)))
        if g.y.sum() > 0:
            r.append(hits / g.y.sum())
    return float(np.mean(p)), float(np.mean(r)) if r else np.nan


def safe(fn, y, s):
    return float(fn(y, s)) if len(np.unique(y)) > 1 else np.nan

# COMMAND ----------

# MAGIC %md ## Walk-forward backtest (purged)

# COMMAND ----------

fold_rows, oof = [], []
starts = list(range(FIRST_TEST, len(weeks) - WINDOW + 1, WINDOW))
for fold, ts in enumerate(starts, 1):
    test = data[(data.week_idx >= ts) & (data.week_idx < ts + WINDOW)].copy()
    train = data[data.week_idx < ts - PURGE]
    for name in MODELS:
        s, is_prob = fit_predict(name, train, test)
        test[f"s_{name}"] = s
        p20, r20 = precision_recall_at_k(test, f"s_{name}")
        new = test[test.is_new_risk == 1]
        fold_rows.append(dict(
            fold=fold, model=name, train_rows=len(train), test_rows=len(test),
            test_start=pd.Timestamp(weeks[ts]).date(), test_end=pd.Timestamp(weeks[min(ts + WINDOW, len(weeks)) - 1]).date(),
            test_positive_rate=float(test.y.mean()), roc_auc=safe(roc_auc_score, test.y, s),
            pr_auc=safe(average_precision_score, test.y, s),
            brier=float(brier_score_loss(test.y, s)) if is_prob else np.nan,
            calibration_error=ece(test.y, s) if is_prob else np.nan,
            precision_at_k=p20, recall_at_k=r20,
            new_risk_pr_auc=safe(average_precision_score, new.y, new[f"s_{name}"]),
            new_risk_positive_rate=float(new.y.mean()) if len(new) else np.nan))
    test["fold"] = fold
    oof.append(test)
    print(f"fold {fold:2d} test from {pd.Timestamp(weeks[ts]).date()} | train {len(train):,} rows")

folds = pd.DataFrame(fold_rows)
oof = pd.concat(oof, ignore_index=True)
summary = folds.groupby("model").agg(
    folds=("fold", "count"), roc_auc_mean=("roc_auc", "mean"), roc_auc_std=("roc_auc", "std"),
    pr_auc_mean=("pr_auc", "mean"), pr_auc_std=("pr_auc", "std"), pr_auc_min=("pr_auc", "min"),
    brier_mean=("brier", "mean"), calibration_error_mean=("calibration_error", "mean"), precision_at_k_mean=("precision_at_k", "mean"), recall_at_k_mean=("recall_at_k", "mean"),
    new_risk_pr_auc_mean=("new_risk_pr_auc", "mean"), folds_won_pr_auc=("pr_auc", lambda s: 0)).reset_index()
contest = folds[folds.model.isin(["gradient_boosting"] + BASELINES)]
wins = contest.loc[contest.groupby("fold").pr_auc.idxmax()].model.value_counts()
summary["folds_won_pr_auc"] = summary.model.map(wins).fillna(0).astype(int)
display(summary.sort_values("pr_auc_mean", ascending=False))

# COMMAND ----------

# MAGIC %md ## Threshold, calibration, segments, lead time (gradient boosting, out-of-fold)

# COMMAND ----------

S = "s_gradient_boosting"
prec, rec, thr = precision_recall_curve(oof.y, oof[S])
ok = np.where(rec[:-1] >= TARGET_RECALL)[0]
best = ok[np.argmax(prec[ok])] if len(ok) else int(np.argmax(prec[:-1] * rec[:-1]))
THRESHOLD = float(thr[best])
oof["alert"] = (oof[S] >= THRESHOLD).astype(int)
thr_precision = float(oof[oof.alert == 1].y.mean())
thr_recall = float(oof[oof.y == 1].alert.mean())
alerts_per_week = float(oof.groupby("week_start").alert.sum().mean())
print(f"threshold {THRESHOLD:.3f}: precision {thr_precision:.1%}, recall {thr_recall:.1%}, {alerts_per_week:.0f} alerts/week")

oof["bin"] = pd.cut(oof[S], np.linspace(0, 1, 11), include_lowest=True, labels=False)
calib = oof.groupby("bin").agg(rows=("y", "size"), mean_predicted=(S, "mean"), observed_rate=("y", "mean")).reset_index()

seg_rows = []
for seg in SEGMENTS:
    for val, g in oof.groupby(seg):
        seg_rows.append(dict(segment=seg, value=str(val), rows=len(g), positives=int(g.y.sum()),
                             positive_rate=float(g.y.mean()),
                             pr_auc=safe(average_precision_score, g.y, g[S]) if g.y.sum() >= 5 else np.nan,
                             recall_at_threshold=float(g[g.y == 1].alert.mean()) if g.y.sum() else np.nan,
                             precision_at_threshold=float(g[g.alert == 1].y.mean()) if g.alert.sum() else np.nan))
segments = pd.DataFrame(seg_rows)

# Early-warning lead time: stockout episode starts at week s (stockout now, none the week before).
# A row at week w predicts weeks w+1..w+4, so look at alerts from s-4 .. s-1.
full = df[["medicine_id", "facility_id", "week_start", "stockout_now"]].sort_values(["medicine_id", "facility_id", "week_start"])
full["prev"] = full.groupby(["medicine_id", "facility_id"]).stockout_now.shift(1).fillna(0)
episodes = full[(full.stockout_now == 1) & (full.prev == 0)]
alerts = oof[["medicine_id", "facility_id", "week_start", "alert"]]
test_weeks = set(oof.week_start)
lead_rows = []
for e in episodes.itertuples():
    window = [e.week_start - pd.Timedelta(weeks=k) for k in range(4, 0, -1)]
    if not all(w in test_weeks for w in window):
        continue
    a = alerts[(alerts.medicine_id == e.medicine_id) & (alerts.facility_id == e.facility_id) & alerts.week_start.isin(window)]
    flagged = a[a.alert == 1].week_start
    lead_rows.append(dict(medicine_id=e.medicine_id, facility_id=e.facility_id, stockout_week=e.week_start.date(),
                          detected=len(flagged) > 0,
                          lead_weeks=int((e.week_start - flagged.min()).days // 7) if len(flagged) else 0))
lead = pd.DataFrame(lead_rows)
detected_share = float(lead.detected.mean()) if len(lead) else np.nan
avg_lead = float(lead[lead.detected].lead_weeks.mean()) if len(lead) and lead.detected.any() else np.nan
print(f"stockout episodes in test windows: {len(lead)} | flagged in advance: {detected_share:.0%} | avg lead {avg_lead:.1f} weeks")

# COMMAND ----------

# MAGIC %md ## Explainability: permutation importance on the latest fold

# COMMAND ----------

last_ts = starts[-1]
tr = data[data.week_idx < last_ts - PURGE]
te = data[(data.week_idx >= last_ts) & (data.week_idx < last_ts + WINDOW)]
m_last = HistGradientBoostingClassifier(**HGB_PARAMS).fit(tr[FEATURES], tr.y)
pi = permutation_importance(m_last, te[FEATURES], te.y, scoring="average_precision", n_repeats=5, random_state=42)
importance = pd.DataFrame({"feature": FEATURES, "importance_mean": pi.importances_mean, "importance_std": pi.importances_std}) \
    .sort_values("importance_mean", ascending=False)
display(importance.head(15))

# COMMAND ----------

# MAGIC %md ## Gate + register in Unity Catalog

# COMMAND ----------

sm = summary.set_index("model")
gb = sm.loc["gradient_boosting"]
raw = sm.loc["gradient_boosting_uncalibrated"]
others = sm.loc[BASELINES]
checks = {
    "beats_all_on_pr_auc": bool(gb.pr_auc_mean > others.pr_auc_mean.max()),
    "beats_all_on_precision_at_k": bool(gb.precision_at_k_mean > others.precision_at_k_mean.max()),
    "beats_all_on_new_risk_pr_auc": bool(gb.new_risk_pr_auc_mean > others.new_risk_pr_auc_mean.max()),
    "better_calibrated_than_uncalibrated": bool(gb.calibration_error_mean < raw.calibration_error_mean),
    "ranking_within_0_02_of_uncalibrated": bool(gb.pr_auc_mean >= raw.pr_auc_mean - 0.02),
}
passed = all(checks.values())
MODEL_NAME = f"{CATALOG}.{SCHEMA}.stockout_model"
print("gate:", checks, "->", "PASS" if passed else "FAIL")

mlflow.set_registry_uri("databricks-uc")
with mlflow.start_run(run_name="stockout_validation") as run:
    mlflow.log_params(dict(HGB_PARAMS, first_test_week=FIRST_TEST, window=WINDOW, purge_weeks=PURGE, top_k=TOP_K,
                           target_recall=TARGET_RECALL, folds=len(starts)))
    for r in summary.itertuples():
        mlflow.log_metrics({f"{r.model}_pr_auc": r.pr_auc_mean, f"{r.model}_roc_auc": r.roc_auc_mean,
                            f"{r.model}_precision_at_k": r.precision_at_k_mean, f"{r.model}_new_risk_pr_auc": r.new_risk_pr_auc_mean})
    mlflow.log_metrics(dict(threshold=THRESHOLD, threshold_precision=thr_precision, threshold_recall=thr_recall,
                            alerts_per_week=alerts_per_week, episodes_detected_share=detected_share,
                            avg_lead_weeks=avg_lead if not np.isnan(avg_lead) else 0.0, gate_passed=float(passed)))
    for name, frame in {"folds": folds, "summary": summary, "calibration": calib, "segments": segments,
                        "importance": importance}.items():
        mlflow.log_table(frame.astype(object).where(frame.notna(), None).astype(str), f"validation_{name}.json")
    registered_version = None
    if passed:
        final = make_calibrated().fit(data[FEATURES], data.y)
        sig = infer_signature(data[FEATURES].head(100), final.predict_proba(data[FEATURES].head(100))[:, 1])
        info = mlflow.sklearn.log_model(final, artifact_path="model", signature=sig, input_example=data[FEATURES].head(5),
                                        registered_model_name=MODEL_NAME)
        registered_version = info.registered_model_version
        client = mlflow.MlflowClient()
        client.set_registered_model_alias(MODEL_NAME, "champion", registered_version)
        client.set_model_version_tag(MODEL_NAME, registered_version, "alert_threshold", f"{THRESHOLD:.4f}")
        print(f"registered {MODEL_NAME} v{registered_version} as @champion")

# COMMAND ----------

# MAGIC %md ## Write validation tables

# COMMAND ----------

run_ts = pd.Timestamp.utcnow().tz_localize(None)


def write(frame, name):
    frame = frame.copy()
    frame.insert(0, "validation_run_id", run.info.run_id)
    frame.insert(1, "run_ts", run_ts)
    spark.createDataFrame(frame.astype(object).where(frame.notna(), None)).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(name)


headline = pd.DataFrame([dict(
    model="gradient_boosting", folds=len(starts), pr_auc_mean=gb.pr_auc_mean, roc_auc_mean=gb.roc_auc_mean,
    precision_at_k_mean=gb.precision_at_k_mean, recall_at_k_mean=gb.recall_at_k_mean, new_risk_pr_auc_mean=gb.new_risk_pr_auc_mean,
    best_baseline=others.pr_auc_mean.idxmax(), best_baseline_pr_auc=others.pr_auc_mean.max(),
    calibration_error=gb.calibration_error_mean, uncalibrated_calibration_error=raw.calibration_error_mean,
    brier=gb.brier_mean, uncalibrated_brier=raw.brier_mean,
    alert_threshold=THRESHOLD, threshold_precision=thr_precision, threshold_recall=thr_recall, alerts_per_week=alerts_per_week,
    stockout_episodes=len(lead), episodes_flagged_in_advance=detected_share, avg_lead_weeks=avg_lead,
    gate_passed=passed, registered_model=MODEL_NAME if passed else "", registered_version=str(registered_version) if passed else "",
    **{k: v for k, v in checks.items()})])
write(headline, "gold_model_validation_summary")
write(summary, "gold_model_validation_models")
write(folds, "gold_model_validation_folds")
write(calib, "gold_model_validation_calibration")
write(segments, "gold_model_validation_segments")
write(importance, "gold_model_validation_importance")
display(headline.T)
