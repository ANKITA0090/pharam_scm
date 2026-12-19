# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Material requirements planning (next 12 weeks)
# MAGIC For every purchased ingredient:
# MAGIC 1. **Need**: demand forecast (last 8 weeks, network) ÷ batch size × recipe qty per batch
# MAGIC 2. **Have**: usable lots (released or in QC, not within 30 days of retest/expiry), consumed first-expiry-first-out
# MAGIC 3. **Coming**: open purchase orders, expected at the supplier's **P90 actual lead time** (incl. QC release), not the quoted one
# MAGIC 4. **Short**: first week projected stock falls below safety stock (2 weeks of need) → **need date**
# MAGIC 5. **Order**: quantity rounded up to MOQ / order multiple; best approved supplier that arrives in time
# MAGIC    (price 40%, risk 40%, lead time 20%) or the fastest one if none can; **order-by date**, cost (goods only, no freight)
# MAGIC
# MAGIC Outputs: `gold_mrp_projection` (ingredient × week) and `gold_mrp_plan` (one action row per ingredient).

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
dbutils.widgets.text("horizon_weeks", "12")
dbutils.widgets.text("safety_weeks", "2")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
HORIZON = int(dbutils.widgets.get("horizon_weeks"))
SAFETY_WEEKS = float(dbutils.widgets.get("safety_weeks"))
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

import math
from datetime import timedelta

import numpy as np
import pandas as pd

FAR = pd.Timestamp("2100-01-01")
as_of_week = pd.Timestamp(spark.sql("SELECT MAX(week_start) FROM silver_rm_inventory_weekly").first()[0])
AS_OF = as_of_week + timedelta(days=6)
print("Planning as of", AS_OF.date())

forecast = spark.sql("""
SELECT medicine_id, AVG(weekly) AS forecast_packs_per_week FROM (
  SELECT medicine_id, week_start, SUM(demand_packs) AS weekly FROM silver_fg_inventory_weekly
  WHERE facility_id <> 'PLANT_NJ' AND week_start > date_sub((SELECT MAX(week_start) FROM silver_fg_inventory_weekly), 56)
  GROUP BY ALL) GROUP BY medicine_id""").toPandas()
rs = spark.table("silver_recipe_supply").toPandas()
need = rs.merge(forecast, on="medicine_id")
need["weekly_need"] = need.forecast_packs_per_week / need.batch_size_packs * need.qty_per_batch
weekly_need = need.groupby("ingredient_id").weekly_need.sum()
med_names = spark.table("silver_medicine").select("medicine_id", "medicine_name", "essential_medicine").toPandas()
impacted = rs.merge(med_names, on="medicine_id").groupby("ingredient_id").agg(
    impacted_medicines=("medicine_id", "nunique"),
    impacted_essential=("essential_medicine", "sum"),
    impacted_medicine_names=("medicine_name", lambda s: "; ".join(sorted(s)[:6]) + (" …" if len(s) > 6 else "")))

ingredients = spark.table("silver_ingredient").toPandas().set_index("ingredient_id")
lots = spark.sql("""SELECT ingredient_id, rm_lot_id, status, qty_remaining, release_date,
                           COALESCE(expiry_date, retest_date) AS limit_date
                    FROM silver_rm_lot WHERE status IN ('released', 'quarantine') AND qty_remaining > 0""").toPandas()
lt = spark.table("gold_supplier_ingredient_leadtime").toPandas()
risk = spark.table("gold_supplier_risk").select("supplier_id", "supplier_name", "country", "risk_score", "risk_tier").toPandas()
open_po = spark.sql("""
SELECT po.po_id, po.supplier_id, po.order_date, po.promised_delivery_date, l.ingredient_id, l.qty_ordered
FROM silver_purchase_order po JOIN silver_po_line l USING (po_id) WHERE po.po_status = 'open'""").toPandas()
open_po = open_po.merge(lt[["supplier_id", "ingredient_id", "planning_lead_time_days", "qc_release_days"]],
                        on=["supplier_id", "ingredient_id"], how="left")
for c in ["order_date", "promised_delivery_date"]:
    open_po[c] = pd.to_datetime(open_po[c])
open_po["expected_available"] = np.maximum(
    open_po.order_date + pd.to_timedelta(open_po.planning_lead_time_days, unit="D"),
    open_po.promised_delivery_date + pd.to_timedelta(open_po.qc_release_days, unit="D"))
open_po["expected_available"] = open_po.expected_available.where(open_po.expected_available > AS_OF, AS_OF + timedelta(days=1))
for c in ["release_date", "limit_date"]:
    lots[c] = pd.to_datetime(lots[c])
lots["limit_date"] = lots.limit_date.fillna(FAR)

# COMMAND ----------

# MAGIC %md ## Project each ingredient week by week (FEFO)

# COMMAND ----------

proj_rows, plan_rows = [], []
week_starts = [AS_OF + timedelta(days=1 + 7 * i) for i in range(HORIZON)]

for ing, wneed in weekly_need.items():
    info = ingredients.loc[ing]
    months = info.retest_or_shelf_months
    stock = [dict(qty=r.qty_remaining, avail=max(r.release_date, AS_OF) if r.status == "quarantine" else AS_OF,
                  limit=r.limit_date) for r in lots[lots.ingredient_id == ing].itertuples()]
    usable_now = sum(s["qty"] for s in stock if s["avail"] <= AS_OF and s["limit"] > AS_OF + timedelta(days=30))
    quarantine_now = sum(s["qty"] for s in stock if s["avail"] > AS_OF)
    po_i = open_po[open_po.ingredient_id == ing]
    safety = SAFETY_WEEKS * wneed
    need_date, first_short_week = None, None
    for wi, ws in enumerate(week_starts):
        we = ws + timedelta(days=6)
        receipts = po_i[(po_i.expected_available >= ws) & (po_i.expected_available <= we)].qty_ordered.sum()
        if receipts:
            shelf = FAR if pd.isna(months) else ws + timedelta(days=int(months * 30.44 * 0.85))
            stock.append(dict(qty=float(receipts), avail=ws, limit=shelf))
        expiring = 0.0
        for s in stock:
            if s["qty"] > 0 and s["limit"] <= ws + timedelta(days=30):
                expiring += s["qty"]
                s["qty"] = 0.0
        remaining = wneed
        for s in sorted([s for s in stock if s["qty"] > 0 and s["avail"] <= we], key=lambda s: s["limit"]):
            take = min(s["qty"], remaining)
            s["qty"] -= take
            remaining -= take
            if remaining <= 1e-12:
                break
        end_avail = sum(s["qty"] for s in stock if s["avail"] <= we)
        below = remaining > 1e-9 or end_avail < safety
        if below and need_date is None:
            need_date, first_short_week = ws, wi + 1
        proj_rows.append(dict(ingredient_id=ing, ingredient_name=info.ingredient_name, week_no=wi + 1, week_start=ws.date(),
                              gross_requirement=wneed, scheduled_receipts=float(receipts), expiring_qty=expiring,
                              projected_available_end=end_avail, shortfall_qty=remaining if remaining > 1e-9 else 0.0,
                              safety_stock=safety, below_safety=bool(below), qty_uom=info.base_uom))

    # --- recommendation
    opts = lt[lt.ingredient_id == ing].merge(risk, on="supplier_id", how="left")
    opts = opts.assign(arrival=AS_OF + pd.to_timedelta(opts.planning_lead_time_days, unit="D"))
    fastest = opts.sort_values("arrival").iloc[0]
    rec = dict(ingredient_id=ing, ingredient_name=info.ingredient_name, ingredient_type=info.ingredient_type,
               qty_uom=info.base_uom, weekly_need=wneed, usable_now=usable_now, in_qc_now=quarantine_now,
               open_po_qty=float(po_i.qty_ordered.sum()), open_pos=len(po_i),
               cover_weeks_now=usable_now / wneed if wneed else None, first_shortage_week=first_short_week,
               need_date=need_date.date() if need_date is not None else None,
               fastest_supplier_id=fastest.supplier_id, fastest_arrival_date=fastest.arrival.date())
    if need_date is None:
        rec.update(action="No action", priority=4)
    else:
        feasible = opts[opts.arrival <= need_date].copy()
        if len(feasible):
            feasible["score"] = (0.4 * feasible.current_price_usd / feasible.current_price_usd.min()
                                 + 0.4 * feasible.risk_score.fillna(50) / 100
                                 + 0.2 * feasible.planning_lead_time_days / feasible.planning_lead_time_days.max())
            best = feasible.sort_values("score").iloc[0]
        else:
            best = fastest
        total_need = wneed * HORIZON + safety
        qty = max(total_need - (usable_now + quarantine_now + rec["open_po_qty"]), wneed * 6)
        qty = math.ceil(max(qty, best.moq_qty) / best.order_multiple_qty) * best.order_multiple_qty
        order_by = need_date - timedelta(days=int(best.planning_lead_time_days))
        days_late = (AS_OF - order_by).days
        if best.arrival > need_date:
            action, prio = f"EXPEDITE - order now, arrives {(best.arrival - need_date).days} days after need date", 1
        elif order_by <= AS_OF + timedelta(days=14):
            action, prio = "Order within 2 weeks", 2
        else:
            action, prio = f"Plan order by {order_by.date()}", 3
        rec.update(action=action, priority=prio, recommended_supplier_id=best.supplier_id,
                   recommended_supplier_name=best.supplier_name, supplier_country=best.country,
                   supplier_risk_score=best.risk_score, planning_lead_time_days=int(best.planning_lead_time_days),
                   quoted_lead_time_days=int(best.quoted_lead_time_days), expected_arrival_if_ordered_now=best.arrival.date(),
                   order_by_date=order_by.date(), days_past_order_by=max(days_late, 0),
                   recommended_qty=float(qty), moq_qty=float(best.moq_qty), order_multiple_qty=float(best.order_multiple_qty),
                   unit_price_usd=float(best.current_price_usd), price_uom=best.price_uom,
                   est_cost_usd=round(float(qty * best.current_price_usd), 2))
    plan_rows.append(rec)

proj = pd.DataFrame(proj_rows)
plan = pd.DataFrame(plan_rows).merge(impacted, left_on="ingredient_id", right_index=True, how="left")
plan["as_of_date"] = AS_OF.date()
proj["as_of_date"] = AS_OF.date()

# COMMAND ----------

spark.createDataFrame(proj).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_mrp_projection")
spark.createDataFrame(plan.astype(object).where(plan.notna(), None)).write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable("gold_mrp_plan")
print(plan.action.str.split(" - ").str[0].value_counts())
display(spark.sql("""SELECT ingredient_name, qty_uom, ROUND(cover_weeks_now, 1) AS cover_wks, need_date, action,
                            recommended_supplier_name, recommended_qty, est_cost_usd, impacted_medicines, impacted_essential
                     FROM gold_mrp_plan ORDER BY priority, need_date"""))
