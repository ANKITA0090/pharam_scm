"""SQL for every dataset in the Pharma SCM control tower dashboard (bare table names; catalog/schema come
from the dashboard's dataset defaults). Imported by build_dashboard.py and test_dashboard_queries.py."""

import re

DEFAULT_MEDICINE = "Oseltamivir 75 mg capsule"

# Business-friendly labels. Queries write WAREHOUSE(col) / ACTION(col); expanded at the bottom of this file.
WAREHOUSE_NAMES = {"DC_EAST": "East", "DC_SOUTH": "South", "DC_CENTRAL": "Central", "DC_WEST": "West",
                   "DC_NW": "Northwest", "PLANT_NJ": "Plant (New Jersey)"}
KIND_NAMES = {'API': 'Active ingredient', 'excipient': 'Inactive ingredient', 'packaging': 'Packaging material'}
ACTION_NAMES = {1: "Urgent: order now (will still arrive late)", 2: "Order within 2 weeks",
                3: "Plan an order later", 4: "Enough stock"}
URGENT, ORDER_SOON = ACTION_NAMES[1], ACTION_NAMES[2]

DATASETS = {
    # ---------------- Page 1: Medicine 360 ----------------
    "m_header": ("Medicine summary", """
SELECT r.medicine_name, m.therapeutic_class, initcap(replace(m.dosage_form, '_', ' ')) AS dosage_form, m.pack_description,
       CASE WHEN m.essential_medicine THEN 'Yes' ELSE 'No' END AS essential,
       r.risk_band, r.max_stockout_prob, r.dcs_high_risk, r.min_days_of_supply, r.network_cover_weeks,
       r.top_reasons, c.components, c.components_short
FROM gold_medicine_risk r
JOIN silver_medicine m USING (medicine_id)
JOIN (SELECT rc.medicine_id, COUNT(*) AS components,
             SUM(CASE WHEN p.priority <= 2 THEN 1 ELSE 0 END) AS components_short
      FROM silver_recipe rc LEFT JOIN gold_mrp_plan p USING (ingredient_id)
      GROUP BY rc.medicine_id) c USING (medicine_id)
"""),
    "m_dc_risk": ("Risk by distribution center", """
SELECT m.medicine_name, WAREHOUSE(p.facility_id) AS warehouse, f.city AS dc_city, p.stockout_prob, p.risk_band, p.days_of_supply,
       p.usable_packs, p.network_cover_weeks, p.rm_min_cover_weeks, p.rm_constraining_ingredient, p.risk_reasons
FROM gold_stockout_predictions p
JOIN silver_medicine m USING (medicine_id)
JOIN silver_facility f USING (facility_id)
ORDER BY p.stockout_prob DESC
"""),
    "m_trend": ("Weekly demand and stock", """
SELECT m.medicine_name, WAREHOUSE(i.facility_id) AS warehouse, i.week_start, i.demand_packs, i.fulfilled_packs, i.unmet_packs,
       i.usable_packs, i.expiring_30d_packs, CAST(i.stockout_flag AS INT) AS stockout
FROM silver_fg_inventory_weekly i
JOIN silver_medicine m USING (medicine_id)
WHERE i.facility_id <> 'PLANT_NJ'
"""),
    "m_fg_lots": ("Finished lots on hand", """
SELECT m.medicine_name, WAREHOUSE(l.facility_id) AS warehouse, l.fg_lot_id, l.manufacture_date, l.expiry_date, l.qty_on_hand,
       datediff(l.expiry_date, a.as_of) AS days_to_expiry, l.lot_status
FROM silver_fg_lot l
JOIN silver_medicine m USING (medicine_id)
CROSS JOIN (SELECT date_add(MAX(week_start), 6) AS as_of FROM silver_fg_inventory_weekly) a
WHERE l.qty_on_hand > 0
ORDER BY l.expiry_date
"""),
    "m_recipe": ("Recipe and component cover", """
SELECT m.medicine_name, i.ingredient_name, KIND(i.ingredient_type) AS ingredient_type, rc.component_role,
       rc.qty_per_unit, rc.qty_per_unit_uom, rc.qty_per_batch, rc.qty_uom, rc.batch_size_units,
       p.usable_now, p.in_qc_now, p.open_po_qty, p.cover_weeks_now, p.need_date,
       COALESCE(ACTION(p.priority), 'Made in-house') AS action, s.shared_with_medicines
FROM silver_recipe rc
JOIN silver_medicine m USING (medicine_id)
JOIN silver_ingredient i USING (ingredient_id)
LEFT JOIN gold_mrp_plan p USING (ingredient_id)
JOIN (SELECT ingredient_id, COUNT(DISTINCT medicine_id) - 1 AS shared_with_medicines
      FROM silver_recipe GROUP BY ingredient_id) s USING (ingredient_id)
ORDER BY CASE i.ingredient_type WHEN 'API' THEN 1 WHEN 'excipient' THEN 2 ELSE 3 END, i.ingredient_name
"""),
    "m_rm_lots": ("Raw-material lots", """
SELECT m.medicine_name, i.ingredient_name, l.rm_lot_id, sp.supplier_name, l.received_date, l.release_date,
       l.dating_type, COALESCE(l.expiry_date, l.retest_date) AS limit_date,
       datediff(COALESCE(l.expiry_date, l.retest_date), a.as_of) AS days_to_limit,
       l.qty_remaining, l.qty_uom, l.status
FROM silver_rm_lot l
JOIN silver_recipe rc USING (ingredient_id)
JOIN silver_medicine m ON m.medicine_id = rc.medicine_id
JOIN silver_ingredient i ON i.ingredient_id = l.ingredient_id
LEFT JOIN gold_supplier_risk sp ON sp.supplier_id = l.supplier_id
CROSS JOIN (SELECT date_add(MAX(week_start), 6) AS as_of FROM silver_fg_inventory_weekly) a
WHERE l.qty_remaining > 0 AND l.status IN ('released', 'quarantine')
ORDER BY limit_date
"""),
    "m_suppliers": ("Approved suppliers for this medicine", """
SELECT m.medicine_name, i.ingredient_name, sp.supplier_name, sp.country,
       CASE WHEN a.is_primary THEN 'Primary' ELSE 'Alternate' END AS role,
       a.current_price_usd, a.price_uom, a.transport_mode, a.quoted_lead_time_days,
       lt.p90_actual_lead_time_days, lt.receipts, sp.on_time_rate, sp.risk_score, sp.risk_tier,
       COALESCE(replace(sp.active_disruption_type, '_', ' '), '') AS active_disruption, sp.risk_drivers
FROM silver_recipe rc
JOIN silver_medicine m USING (medicine_id)
JOIN silver_ingredient i USING (ingredient_id)
JOIN silver_approved_supplier_list a USING (ingredient_id)
JOIN gold_supplier_risk sp ON sp.supplier_id = a.supplier_id
LEFT JOIN gold_supplier_ingredient_leadtime lt ON lt.supplier_id = a.supplier_id AND lt.ingredient_id = a.ingredient_id
ORDER BY i.ingredient_name, a.is_primary DESC, sp.risk_score DESC
"""),
    "m_orders": ("Recommended orders for this medicine", """
SELECT m.medicine_name, p.ingredient_name, ACTION(p.priority) AS action, p.action AS action_detail,
       p.need_date, p.order_by_date, p.recommended_supplier_name, p.supplier_country, p.recommended_qty, p.qty_uom,
       p.planning_lead_time_days, p.expected_arrival_if_ordered_now, p.est_cost_usd, p.impacted_medicines
FROM gold_mrp_plan p
JOIN silver_recipe rc USING (ingredient_id)
JOIN silver_medicine m ON m.medicine_id = rc.medicine_id
WHERE p.priority < 4
ORDER BY p.priority, p.need_date
"""),
    # ---------------- Page 2: Network overview ----------------
    "n_medicines": ("Medicine risk (network)", """
SELECT r.medicine_name, r.therapeutic_class, initcap(replace(r.dosage_form, '_', ' ')) AS dosage_form,
       CASE WHEN r.essential_medicine THEN 'Yes' ELSE 'No' END AS essential,
       r.risk_band, r.max_stockout_prob, r.dcs_high_risk, r.min_days_of_supply, r.rm_constraining_ingredient,
       r.top_reasons,
       CASE WHEN r.risk_band = 'High' THEN 1 ELSE 0 END AS is_high,
       CASE WHEN r.risk_band = 'High' AND r.essential_medicine THEN 1 ELSE 0 END AS is_high_essential
FROM gold_medicine_risk r
ORDER BY r.max_stockout_prob DESC
"""),
    "n_dc": ("Medicine x DC risk", """
SELECT WAREHOUSE(p.facility_id) AS warehouse, m.therapeutic_class, initcap(replace(m.dosage_form, '_', ' ')) AS dosage_form,
       CASE WHEN m.essential_medicine THEN 'Yes' ELSE 'No' END AS essential,
       p.risk_band, CASE WHEN p.risk_band = 'High' THEN 1 ELSE 0 END AS is_alert
FROM gold_stockout_predictions p JOIN silver_medicine m USING (medicine_id)
"""),
    "n_trend": ("Weekly stockouts (network)", """
SELECT i.week_start, WAREHOUSE(i.facility_id) AS warehouse, m.therapeutic_class, initcap(replace(m.dosage_form, '_', ' ')) AS dosage_form,
       CASE WHEN m.essential_medicine THEN 'Yes' ELSE 'No' END AS essential,
       CAST(i.stockout_flag AS INT) AS stockout, i.unmet_packs, i.demand_packs
FROM silver_fg_inventory_weekly i JOIN silver_medicine m USING (medicine_id)
WHERE i.facility_id <> 'PLANT_NJ'
  AND i.week_start > date_sub((SELECT MAX(week_start) FROM silver_fg_inventory_weekly), 364)
"""),
    # ---------------- Page 3: Suppliers & planning ----------------
    "s_suppliers": ("Supplier risk", """
SELECT supplier_id, supplier_name, KIND(supplier_category) AS supplier_category, country AS supplier_country, risk_tier, risk_score,
       on_time_rate, avg_actual_lead_time_days, p90_actual_lead_time_days, lead_time_gap_days, reject_rate,
       price_change_12m_pct AS price_change_12m, spend_usd, single_source_ingredients,
       COALESCE(replace(active_disruption_type, '_', ' '), '') AS active_disruption, risk_drivers,
       CASE WHEN risk_tier = 'High' THEN 1 ELSE 0 END AS is_high
FROM gold_supplier_risk WHERE receipts > 0
ORDER BY risk_score DESC
"""),
    "s_orders": ("Order recommendations", """
SELECT p.ingredient_name, KIND(p.ingredient_type) AS ingredient_type, ACTION(p.priority) AS action, p.action AS action_detail,
       p.priority, p.cover_weeks_now, p.need_date, p.order_by_date, p.recommended_supplier_name,
       p.supplier_country, s.risk_tier AS supplier_risk_tier, p.recommended_qty, p.qty_uom, p.unit_price_usd,
       p.est_cost_usd, p.impacted_medicines, p.impacted_essential, p.impacted_medicine_names,
       CASE WHEN p.priority = 1 THEN 1 ELSE 0 END AS is_expedite
FROM gold_mrp_plan p LEFT JOIN gold_supplier_risk s ON s.supplier_id = p.recommended_supplier_id
WHERE p.priority < 4
ORDER BY p.priority, p.need_date
"""),
    "s_expiry": ("Expiry risk", """
SELECT CASE e.stock_type WHEN 'raw_material' THEN 'Ingredient' ELSE 'Finished medicine' END AS stock_type, e.item_name, COALESCE(KIND(i.ingredient_type), 'Finished medicine') AS ingredient_type, e.lot_id,
       WAREHOUSE(e.facility_id) AS warehouse, e.limit_date, e.days_to_limit, e.qty, e.qty_at_risk, e.qty_uom, e.value_at_risk_usd
FROM gold_expiry_risk e LEFT JOIN silver_ingredient i ON i.ingredient_id = e.item_id
WHERE e.qty_at_risk > 0
ORDER BY e.value_at_risk_usd DESC
"""),
}


def _expand(sql):
    wh = lambda m: "CASE " + m.group(1) + " " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in WAREHOUSE_NAMES.items()) + " ELSE " + m.group(1) + " END"
    ac = lambda m: "CASE " + m.group(1) + " " + " ".join(f"WHEN {k} THEN '{v}'" for k, v in ACTION_NAMES.items()) + " END"
    kd = lambda m: "CASE " + m.group(1) + " " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in KIND_NAMES.items()) + " ELSE " + m.group(1) + " END"
    return re.sub(r"KIND\(([\w.]+)\)", kd, re.sub(r"ACTION\(([\w.]+)\)", ac, re.sub(r"WAREHOUSE\(([\w.]+)\)", wh, sql)))


DATASETS = {k: (v[0], _expand(v[1])) for k, v in DATASETS.items()}
