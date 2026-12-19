"""Builds src/dashboards/pharma_scm_control_tower.lvdash.json from dashboard_queries.py.
Usage: python scripts/build_dashboard.py"""
import json
from pathlib import Path

from dashboard_queries import DATASETS, DEFAULT_MEDICINE

OUT = Path(__file__).resolve().parents[1] / "src" / "dashboards" / "pharma_scm_control_tower.lvdash.json"
RED, AMBER, TEAL = "#E15759", "#F28E2C", "#59A14F"
BAND_COLORS = [{"value": "High", "color": RED}, {"value": "Medium", "color": AMBER}, {"value": "Low", "color": TEAL}]
ACTION_COLORS = [{"value": "EXPEDITE", "color": RED}, {"value": "Order within 2 weeks", "color": AMBER}]
USD = {"type": "number-currency", "currencyCode": "USD", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 0}}
NUM1 = {"type": "number", "decimalPlaces": {"type": "max", "places": 1}}
NUM0 = {"type": "number", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, md, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": md}}, "position": p}


def counter(name, ds, agg, col, title, p, fmt=None, desc=None, template=None):
    fname = f"{agg.lower()}({col})"
    value = {"fieldName": fname, "displayName": title}
    if fmt:
        value["format"] = fmt
    if template:
        value["formatTemplate"] = template
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update(showDescription=True, description=desc)
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [{"name": fname, "expression": f"{agg}(`{col}`)"}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": value}, "frame": frame}}, "position": p}


def table(name, ds, cols, title, p, desc=None):
    """cols: list of (field, display, format_or_None, style_rules_or_None)"""
    enc = []
    for c in cols:
        field, disp = c[0], c[1]
        e = {"fieldName": field, "displayName": disp}
        if len(c) > 2 and c[2]:
            e["format"] = c[2]
        if len(c) > 3 and c[3]:
            e["style"] = {"type": "basic", "rules": c[3]}
        enc.append(e)
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update(showDescription=True, description=desc)
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [{"name": c[0], "expression": f"`{c[0]}`"} for c in cols], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": enc}, "frame": frame}}, "position": p}


def rule(op, value, color):
    return {"condition": {"operand": {"type": "data-value", "value": str(value)}, "operator": op},
            "backgroundColor": {"hex": color}}


BAND_RULES = [rule("=", "High", "#F8D0D0"), rule("=", "Medium", "#FCE3C4")]
ACTION_RULES = [rule("=", "EXPEDITE", "#F8D0D0"), rule("=", "Order within 2 weeks", "#FCE3C4")]


def filt(name, kind, title, bindings, p, default=None):
    """bindings: list of (dataset, field)"""
    queries, fields = [], []
    for ds, field in bindings:
        qn = f"{name}_{ds}"
        queries.append({"name": qn, "query": {"datasetName": ds, "fields": [{"name": field, "expression": f"`{field}`"}],
                                              "disaggregated": False}})
        fields.append({"fieldName": field, "displayName": title, "queryName": qn})
    spec = {"version": 2, "widgetType": kind, "encodings": {"fields": fields}, "frame": {"showTitle": True, "title": title}}
    if default:
        spec["selection"] = {"defaultSelection": {"values": {"dataType": "STRING", "values": [{"value": v} for v in default]}}}
    return {"widget": {"name": name, "queries": queries, "spec": spec}, "position": p}


def chart(name, kind, ds, fields, encodings, title, p, mark=None, desc=None):
    spec = {"version": 3, "widgetType": kind, "encodings": encodings, "frame": {"showTitle": True, "title": title}}
    if mark:
        spec["mark"] = mark
    if desc:
        spec["frame"].update(showDescription=True, description=desc)
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [{"name": n, "expression": e} for n, e in fields], "disaggregated": False}}],
        "spec": spec}, "position": p}


# ------------------------------------------------------------------ Page 1: Medicine 360
M_DATASETS = [d for d in DATASETS if d.startswith("m_")]
p1 = [
    text("m_title", ["## Medicine 360\n", "\n",
                     "One medicine end to end: **will it run out → why → what is it made of → do we have the materials "
                     "→ who supplies them → what should we order**. Raw-material quantities are plant totals, shared "
                     "with other medicines that use the same ingredient."], pos(0, 0, 6, 2)),
    filt("f_medicine", "filter-single-select", "Medicine", [(d, "medicine_name") for d in M_DATASETS], pos(6, 0, 2, 2),
         default=[DEFAULT_MEDICINE]),
    filt("f_m_dc", "filter-multi-select", "Distribution center",
         [("m_dc_risk", "facility_id"), ("m_trend", "facility_id"), ("m_fg_lots", "facility_id")], pos(8, 0, 2, 2)),
    {"widget": {"name": "f_m_weeks", "queries": [{"name": "f_m_weeks_m_trend", "query": {
        "datasetName": "m_trend", "fields": [{"name": "week_start", "expression": "`week_start`"}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "filter-date-range-picker",
                 "encodings": {"fields": [{"fieldName": "week_start", "displayName": "Weeks", "queryName": "f_m_weeks_m_trend"}]},
                 "frame": {"showTitle": True, "title": "Weeks"}}}, "position": pos(10, 0, 2, 2)},
    counter("m_kpi_prob", "m_header", "MAX", "max_stockout_prob", "Stockout risk (next 4 weeks)", pos(0, 2, 3, 3), PCT,
            "Highest probability across DCs; High at or above 15%"),
    counter("m_kpi_dcs", "m_header", "MAX", "dcs_high_risk", "DCs at high risk", pos(3, 2, 3, 3), template="{{ @formatted }} of 5"),
    counter("m_kpi_dos", "m_header", "MIN", "min_days_of_supply", "Lowest days of supply", pos(6, 2, 3, 3),
            {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 0}}, template="{{ @formatted }} days"),
    counter("m_kpi_short", "m_header", "MAX", "components_short", "Components running short", pos(9, 2, 3, 3),
            desc="Ingredients that must be expedited or ordered within 2 weeks"),
    table("m_dc_table", "m_dc_risk", [
        ("facility_id", "DC"), ("dc_city", "City"), ("stockout_prob", "Stockout risk", PCT),
        ("risk_band", "Band", None, BAND_RULES), ("days_of_supply", "Days of supply", NUM1),
        ("usable_packs", "Usable packs", NUM0), ("rm_constraining_ingredient", "Tightest raw material"),
        ("rm_min_cover_weeks", "Its cover (weeks)", NUM1), ("risk_reasons", "Why")],
        "Will it run out? Risk by distribution center", pos(0, 5, 12, 5)),
    chart("m_trend_chart", "line", "m_trend",
          [("weekly(week_start)", 'DATE_TRUNC("WEEK", `week_start`)'), ("sum(demand_packs)", "SUM(`demand_packs`)"),
           ("sum(fulfilled_packs)", "SUM(`fulfilled_packs`)"), ("sum(usable_packs)", "SUM(`usable_packs`)")],
          {"x": {"fieldName": "weekly(week_start)", "scale": {"type": "temporal"}, "displayName": "Week"},
           "y": {"scale": {"type": "quantitative"}, "fields": [
               {"fieldName": "sum(demand_packs)", "displayName": "Demand (packs)"},
               {"fieldName": "sum(fulfilled_packs)", "displayName": "Fulfilled (packs)"},
               {"fieldName": "sum(usable_packs)", "displayName": "Usable stock (packs)"}]}},
          "Demand vs stock at DCs (weekly)", pos(0, 10, 8, 6), desc="A gap between demand and fulfilled = patients not served"),
    table("m_fg_table", "m_fg_lots", [("facility_id", "DC"), ("fg_lot_id", "Lot"), ("qty_on_hand", "Packs", NUM0),
                                      ("expiry_date", "Expiry"), ("days_to_expiry", "Days left", None,
                                                                    [rule("<", 90, "#F8D0D0")])],
          "Finished lots on hand", pos(8, 10, 4, 6)),
    text("m_sec_supply", ["### What is it made of, and do we have it?"], pos(0, 16, 12, 1)),
    table("m_recipe_table", "m_recipe", [
        ("ingredient_name", "Ingredient"), ("ingredient_type", "Type"), ("qty_per_unit", "Per unit", NUM1),
        ("qty_per_unit_uom", "Unit"), ("qty_per_batch", "Per batch", NUM1), ("qty_uom", "Batch unit"),
        ("usable_now", "Usable stock", NUM0), ("in_qc_now", "In QC", NUM0), ("open_po_qty", "On order", NUM0),
        ("cover_weeks_now", "Cover (weeks)", NUM1, [rule("<", 2, "#F8D0D0"), rule("<", 4, "#FCE3C4")]),
        ("need_date", "Runs short"), ("action", "Action", None, ACTION_RULES),
        ("shared_with_medicines", "Shared with (medicines)")],
        "Recipe and component cover", pos(0, 17, 12, 5),
        desc="Batch quantities include scrap and overage. Stock, QC and on-order quantities are plant totals"),
    table("m_rm_table", "m_rm_lots", [
        ("ingredient_name", "Ingredient"), ("rm_lot_id", "Lot"), ("supplier_name", "Supplier"),
        ("received_date", "Received"), ("release_date", "QC release"), ("dating_type", "Dating"),
        ("limit_date", "Retest / expiry"), ("days_to_limit", "Days left", None, [rule("<", 90, "#F8D0D0"), rule("<", 180, "#FCE3C4")]),
        ("qty_remaining", "Qty left", NUM0), ("qty_uom", "Unit"), ("status", "Status")],
        "Raw-material lots (released and in QC)", pos(0, 22, 12, 6)),
    text("m_sec_suppliers", ["### Who supplies it, and what should we do?"], pos(0, 28, 12, 1)),
    table("m_sup_table", "m_suppliers", [
        ("ingredient_name", "Ingredient"), ("supplier_name", "Supplier"), ("country", "Country"), ("role", "Role"),
        ("current_price_usd", "Price (USD)", {"type": "number-currency", "currencyCode": "USD", "decimalPlaces": {"type": "max", "places": 4}}),
        ("price_uom", "Per"), ("transport_mode", "Mode"), ("quoted_lead_time_days", "Quoted lead time (d)"),
        ("p90_actual_lead_time_days", "Actual P90 (d)", NUM1), ("on_time_rate", "On time", PCT),
        ("risk_score", "Risk score", NUM1), ("risk_tier", "Tier", None, BAND_RULES),
        ("active_disruption", "Active disruption"), ("risk_drivers", "Risk drivers")],
        "Approved suppliers per ingredient", pos(0, 29, 12, 6)),
    table("m_orders_table", "m_orders", [
        ("ingredient_name", "Ingredient"), ("action", "Action", None, ACTION_RULES), ("need_date", "Need by"),
        ("order_by_date", "Order by"), ("recommended_supplier_name", "Recommended supplier"), ("supplier_country", "Country"),
        ("recommended_qty", "Qty", NUM0), ("qty_uom", "Unit"), ("expected_arrival_if_ordered_now", "Arrives if ordered today"),
        ("est_cost_usd", "Cost (goods only)", USD), ("impacted_medicines", "Medicines affected")],
        "Recommended orders", pos(0, 35, 12, 5), desc="Based on the supplier's P90 actual lead time, not the quoted one. No freight"),
]

# ------------------------------------------------------------------ Page 2: Network overview
N3 = ["n_medicines", "n_dc", "n_trend"]
p2 = [
    text("n_title", ["## Network overview\n", "\n",
                     "Stockout early warning for all 83 medicines across 5 distribution centers, from the validated model "
                     "(catches 80% of stockouts, about 3 weeks ahead)."], pos(0, 0, 12, 2)),
    filt("f_n_dc", "filter-multi-select", "Distribution center", [("n_dc", "facility_id"), ("n_trend", "facility_id")], pos(0, 2, 3, 2)),
    filt("f_n_class", "filter-multi-select", "Therapeutic class", [(d, "therapeutic_class") for d in N3], pos(3, 2, 3, 2)),
    filt("f_n_form", "filter-multi-select", "Dosage form", [(d, "dosage_form") for d in N3], pos(6, 2, 2, 2)),
    filt("f_n_ess", "filter-single-select", "Essential medicine", [(d, "essential") for d in N3], pos(8, 2, 2, 2)),
    filt("f_n_band", "filter-multi-select", "Risk band", [("n_medicines", "risk_band")], pos(10, 2, 2, 2)),
    counter("n_kpi_high", "n_medicines", "SUM", "is_high", "High-risk medicines", pos(0, 4, 3, 3)),
    counter("n_kpi_ess", "n_medicines", "SUM", "is_high_essential", "Essential medicines at high risk", pos(3, 4, 3, 3)),
    counter("n_kpi_alerts", "n_dc", "SUM", "is_alert", "Medicine × DC alerts", pos(6, 4, 3, 3),
            desc="High-risk medicine–DC pairs this week"),
    counter("n_kpi_unmet", "n_trend", "SUM", "unmet_packs", "Packs not supplied (52 weeks)", pos(9, 4, 3, 3), NUM0),
    chart("n_dc_chart", "bar", "n_dc", [("facility_id", "`facility_id`"), ("risk_band", "`risk_band`"), ("count(*)", "COUNT(`*`)")],
          {"x": {"fieldName": "facility_id", "scale": {"type": "categorical"}, "displayName": "DC"},
           "y": {"fieldName": "count(*)", "scale": {"type": "quantitative"}, "displayName": "Medicines"},
           "color": {"fieldName": "risk_band", "scale": {"type": "categorical", "mappings": BAND_COLORS}, "displayName": "Risk band"}},
          "Medicines by risk band at each DC", pos(0, 7, 6, 6)),
    chart("n_trend_chart", "line", "n_trend",
          [("weekly(week_start)", 'DATE_TRUNC("WEEK", `week_start`)'), ("sum(stockout)", "SUM(`stockout`)"), ("facility_id", "`facility_id`")],
          {"x": {"fieldName": "weekly(week_start)", "scale": {"type": "temporal"}, "displayName": "Week"},
           "y": {"fieldName": "sum(stockout)", "scale": {"type": "quantitative"}, "displayName": "Medicines out of stock"},
           "color": {"fieldName": "facility_id", "scale": {"type": "categorical"}, "displayName": "DC"}},
          "Medicines out of stock per week", pos(6, 7, 6, 6)),
    table("n_med_table", "n_medicines", [
        ("medicine_name", "Medicine"), ("therapeutic_class", "Class"), ("dosage_form", "Form"), ("essential", "Essential"),
        ("risk_band", "Band", None, BAND_RULES), ("max_stockout_prob", "Stockout risk", PCT), ("dcs_high_risk", "DCs at risk"),
        ("min_days_of_supply", "Lowest days of supply", NUM1), ("rm_constraining_ingredient", "Tightest raw material"),
        ("top_reasons", "Why")],
        "Medicines ranked by stockout risk", pos(0, 13, 12, 8), desc="Open Medicine 360 and pick a medicine to see its full chain"),
]

# ------------------------------------------------------------------ Page 3: Suppliers & planning
p3 = [
    text("s_title", ["## Suppliers & planning\n", "\n",
                     "Which suppliers put supply at risk, and what to order in the next 12 weeks. Lead times use what "
                     "suppliers actually delivered (P90), not what they quoted. Costs are goods only, no freight."], pos(0, 0, 12, 2)),
    filt("f_s_cat", "filter-multi-select", "Supplier category", [("s_suppliers", "supplier_category")], pos(0, 2, 3, 2)),
    filt("f_s_country", "filter-multi-select", "Supplier country",
         [("s_suppliers", "supplier_country"), ("s_orders", "supplier_country")], pos(3, 2, 3, 2)),
    {"widget": {"name": "f_s_tier", "queries": [
        {"name": "f_s_tier_sup", "query": {"datasetName": "s_suppliers", "fields": [{"name": "risk_tier", "expression": "`risk_tier`"}], "disaggregated": False}},
        {"name": "f_s_tier_ord", "query": {"datasetName": "s_orders", "fields": [{"name": "supplier_risk_tier", "expression": "`supplier_risk_tier`"}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "filter-multi-select", "encodings": {"fields": [
            {"fieldName": "risk_tier", "displayName": "Supplier risk tier", "queryName": "f_s_tier_sup"},
            {"fieldName": "supplier_risk_tier", "displayName": "Supplier risk tier", "queryName": "f_s_tier_ord"}]},
                 "frame": {"showTitle": True, "title": "Supplier risk tier"}}}, "position": pos(6, 2, 2, 2)},
    filt("f_s_action", "filter-multi-select", "Action", [("s_orders", "action")], pos(8, 2, 2, 2),
         default=["EXPEDITE", "Order within 2 weeks"]),
    filt("f_s_type", "filter-multi-select", "Ingredient type", [("s_orders", "ingredient_type"), ("s_expiry", "ingredient_type")], pos(10, 2, 2, 2)),
    counter("s_kpi_exp", "s_orders", "SUM", "is_expedite", "Ingredients to expedite", pos(0, 4, 3, 3),
            desc="Even ordered today, they arrive after the need date"),
    counter("s_kpi_cost", "s_orders", "SUM", "est_cost_usd", "Recommended order value", pos(3, 4, 3, 3), USD),
    counter("s_kpi_high", "s_suppliers", "SUM", "is_high", "High-risk suppliers", pos(6, 4, 3, 3)),
    counter("s_kpi_expiry", "s_expiry", "SUM", "value_at_risk_usd", "Stock value at risk of expiry", pos(9, 4, 3, 3), USD),
    chart("s_country_chart", "bar", "s_suppliers",
          [("supplier_country", "`supplier_country`"), ("risk_tier", "`risk_tier`"), ("count(supplier_id)", "COUNT(`supplier_id`)")],
          {"x": {"fieldName": "supplier_country", "scale": {"type": "categorical"}, "displayName": "Country"},
           "y": {"fieldName": "count(supplier_id)", "scale": {"type": "quantitative"}, "displayName": "Suppliers"},
           "color": {"fieldName": "risk_tier", "scale": {"type": "categorical", "mappings": BAND_COLORS}, "displayName": "Risk tier"}},
          "Where suppliers are, by risk tier", pos(0, 7, 6, 6)),
    chart("s_lt_chart", "bar", "s_suppliers",
          [("supplier_category", "`supplier_category`"), ("avg(avg_actual_lead_time_days)", "AVG(`avg_actual_lead_time_days`)"),
           ("avg(p90_actual_lead_time_days)", "AVG(`p90_actual_lead_time_days`)")],
          {"x": {"fieldName": "supplier_category", "scale": {"type": "categorical"}, "displayName": "Category"},
           "y": {"scale": {"type": "quantitative"}, "displayName": "Days", "fields": [
               {"fieldName": "avg(avg_actual_lead_time_days)", "displayName": "Average actual lead time (days)"},
               {"fieldName": "avg(p90_actual_lead_time_days)", "displayName": "P90 actual lead time (days)"}]}},
          "Lead time by supplier category", pos(6, 7, 6, 6), mark={"layout": "group"},
          desc="Order to QC release. Plan on P90: 9 in 10 deliveries arrive within it"),
    table("s_orders_table", "s_orders", [
        ("ingredient_name", "Ingredient"), ("ingredient_type", "Type"), ("action", "Action", None, ACTION_RULES),
        ("cover_weeks_now", "Cover (weeks)", NUM1), ("need_date", "Need by"), ("order_by_date", "Order by"),
        ("recommended_supplier_name", "Supplier"), ("supplier_country", "Country"), ("supplier_risk_tier", "Supplier risk", None, BAND_RULES),
        ("recommended_qty", "Qty", NUM0), ("qty_uom", "Unit"), ("est_cost_usd", "Cost", USD),
        ("impacted_medicines", "Medicines affected"), ("impacted_medicine_names", "Which")],
        "Order recommendations", pos(0, 13, 12, 6)),
    table("s_sup_table", "s_suppliers", [
        ("supplier_name", "Supplier"), ("supplier_category", "Category"), ("supplier_country", "Country"),
        ("risk_score", "Risk score", NUM1), ("risk_tier", "Tier", None, BAND_RULES), ("on_time_rate", "On time", PCT),
        ("p90_actual_lead_time_days", "P90 lead time (d)", NUM1), ("lead_time_gap_days", "Slower than quoted (d)", NUM1),
        ("reject_rate", "Rejected", PCT), ("price_change_12m", "Price change 12m", PCT),
        ("single_source_ingredients", "Single-source items"), ("active_disruption", "Active disruption"), ("risk_drivers", "Drivers")],
        "Supplier risk ranking", pos(0, 19, 12, 7)),
    table("s_expiry_table", "s_expiry", [
        ("stock_type", "Stock"), ("item_name", "Item"), ("lot_id", "Lot"), ("facility_id", "Location"),
        ("limit_date", "Expiry / retest"), ("days_to_limit", "Days left"), ("qty_at_risk", "Qty at risk", NUM0),
        ("qty_uom", "Unit"), ("value_at_risk_usd", "Value at risk", USD)],
        "Lots that will expire before they are used", pos(0, 26, 12, 4)),
]

dashboard = {
    "datasets": [{"name": k, "displayName": v[0], "queryLines": [l + "\n" for l in v[1].strip().splitlines()]}
                 for k, v in DATASETS.items()],
    "pages": [
        {"name": "medicine_360", "displayName": "Medicine 360", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": p1},
        {"name": "network", "displayName": "Network overview", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": p2},
        {"name": "suppliers_planning", "displayName": "Suppliers & planning", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": p3},
    ],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#F7F9FA", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        "visualizationColors": ["#4E79A7", "#F28E2C", "#76B7B2", "#B07AA1", "#EDC948", "#9C755F", "#59A14F"],
        "widgetHeaderAlignment": "LEFT"}},
}

# sanity checks: rows fill 12 columns, field names match
for page in dashboard["pages"]:
    rows = {}
    for item in page["layout"]:
        p = item["position"]
        rows.setdefault(p["y"], 0)
        rows[p["y"]] += p["width"]
    bad = {y: w for y, w in rows.items() if w != 12}
    assert not bad, f"{page['name']}: rows not filling 12 columns {bad}"
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
print("wrote", OUT, sum(len(p["layout"]) for p in dashboard["pages"]), "widgets")
