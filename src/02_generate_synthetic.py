# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Generate synthetic supply chain data (planning model)
# MAGIC Real medicine names, active ingredients, strengths and typical excipients/packaging; everything else synthetic
# MAGIC and fully linked. All supplier and carrier names are fictional. Prices in **USD**, metric units, **no freight cost**.
# MAGIC
# MAGIC ```
# MAGIC medicine ─< recipe (qty per batch + uom) >─ ingredient ─< approved_supplier_list >─ supplier
# MAGIC     │                                           │                │
# MAGIC  fg_lot / fg_inventory_weekly            rm_lot / rm_inventory_weekly   supplier_price_history
# MAGIC  (plant + 5 DCs, mfg/expiry dates)       (plant, mfg/retest/expiry)     purchase_order ─< po_line ─< goods_receipt
# MAGIC     │                                           │
# MAGIC  production_batch ─< batch_consumption (which raw-material lots went into which batch)
# MAGIC ```
# MAGIC Weekly simulation, 104 weeks: suppliers → plant (QC release) → production (needs usable raw material) → DCs → demand.
# MAGIC Disruptions are **planted** and flow through lead times, fill rates, QC rejects and price surcharges into
# MAGIC raw-material shortages, delayed batches and DC stockouts.

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
dbutils.widgets.text("seed", "42")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SEED = int(dbutils.widgets.get("seed"))
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

import math
from collections import defaultdict
from datetime import date, timedelta

import numpy as np
import pandas as pd

rng = np.random.default_rng(SEED)
START = date(2024, 12, 30)  # a Monday
N_WEEKS = 104
WEEKS = [START + timedelta(weeks=i) for i in range(N_WEEKS)]
END = WEEKS[-1] + timedelta(days=6)
FAR = date(2100, 1, 1)


def add_months(d, m):
    return d + timedelta(days=int(round(m * 30.44)))


def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


def round_up(q, multiple):
    return math.ceil(q / multiple) * multiple

# COMMAND ----------

# MAGIC %md ## Facilities

# COMMAND ----------

PLANT = "PLANT_NJ"
PLANT_LAT, PLANT_LON = 40.4862, -74.4518
facilities = pd.DataFrame(
    [
        (PLANT, "Manufacturing Plant New Jersey", "PLANT", "New Brunswick, NJ", PLANT_LAT, PLANT_LON, 0.0),
        ("DC_EAST", "Distribution Center East", "DC", "Newark, NJ", 40.7357, -74.1724, 1.3),
        ("DC_SOUTH", "Distribution Center South", "DC", "Atlanta, GA", 33.7490, -84.3880, 1.0),
        ("DC_CENTRAL", "Distribution Center Central", "DC", "Chicago, IL", 41.8781, -87.6298, 1.0),
        ("DC_WEST", "Distribution Center West", "DC", "Los Angeles, CA", 34.0522, -118.2437, 1.2),
        ("DC_NW", "Distribution Center Northwest", "DC", "Seattle, WA", 47.6062, -122.3321, 0.6),
    ],
    columns=["facility_id", "facility_name", "facility_type", "city", "latitude", "longitude", "demand_share"],
)
DCS = facilities[facilities.facility_type == "DC"].reset_index(drop=True)
SHARE = dict(zip(DCS.facility_id, DCS.demand_share))
TOTAL_SHARE = sum(SHARE.values())

# COMMAND ----------

# MAGIC %md ## Medicines (real generics, strengths with units, packs)

# COMMAND ----------

# (medicine, api, class, form, [(strength, uom)], cold_chain, essential, seasonality)
DRUGS = [
    ("amoxicillin", "amoxicillin", "Antibiotic", "capsule", [(250, "mg"), (500, "mg")], False, True, "respiratory"),
    ("amoxicillin", "amoxicillin", "Antibiotic", "oral_suspension", [(125, "mg"), (250, "mg")], False, True, "respiratory"),
    ("azithromycin", "azithromycin", "Antibiotic", "tablet", [(250, "mg"), (500, "mg")], False, True, "respiratory"),
    ("cefazolin", "cefazolin", "Antibiotic", "injection", [(1000, "mg"), (2000, "mg")], False, True, "none"),
    ("ceftriaxone", "ceftriaxone", "Antibiotic", "injection", [(500, "mg"), (1000, "mg")], False, True, "respiratory"),
    ("doxycycline", "doxycycline", "Antibiotic", "capsule", [(100, "mg")], False, True, "none"),
    ("ciprofloxacin", "ciprofloxacin", "Antibiotic", "tablet", [(250, "mg"), (500, "mg")], False, True, "none"),
    ("vancomycin", "vancomycin", "Antibiotic", "injection", [(500, "mg"), (1000, "mg")], False, True, "none"),
    ("oseltamivir", "oseltamivir", "Antiviral", "capsule", [(30, "mg"), (75, "mg")], False, True, "flu"),
    ("acyclovir", "acyclovir", "Antiviral", "tablet", [(400, "mg"), (800, "mg")], False, True, "none"),
    ("albuterol", "albuterol", "Respiratory", "inhaler", [(90, "mcg")], False, True, "respiratory"),
    ("montelukast", "montelukast", "Respiratory", "tablet", [(10, "mg")], False, False, "respiratory"),
    ("prednisone", "prednisone", "Corticosteroid", "tablet", [(5, "mg"), (10, "mg"), (20, "mg")], False, True, "none"),
    ("dexamethasone", "dexamethasone", "Corticosteroid", "injection", [(4, "mg"), (10, "mg")], False, True, "none"),
    ("methylprednisolone", "methylprednisolone", "Corticosteroid", "injection", [(40, "mg"), (125, "mg")], False, True, "none"),
    ("insulin glargine", "insulin glargine", "Antidiabetic", "injection", [(1000, "IU")], True, True, "none"),
    ("insulin lispro", "insulin lispro", "Antidiabetic", "injection", [(1000, "IU")], True, True, "none"),
    ("metformin", "metformin", "Antidiabetic", "tablet", [(500, "mg"), (850, "mg"), (1000, "mg")], False, True, "none"),
    ("glipizide", "glipizide", "Antidiabetic", "tablet", [(5, "mg"), (10, "mg")], False, False, "none"),
    ("semaglutide", "semaglutide", "Antidiabetic", "injection", [(0.5, "mg"), (1.0, "mg")], True, False, "none"),
    ("atorvastatin", "atorvastatin", "Cardiovascular", "tablet", [(10, "mg"), (20, "mg"), (40, "mg"), (80, "mg")], False, True, "none"),
    ("lisinopril", "lisinopril", "Cardiovascular", "tablet", [(10, "mg"), (20, "mg")], False, True, "none"),
    ("amlodipine", "amlodipine", "Cardiovascular", "tablet", [(5, "mg"), (10, "mg")], False, True, "none"),
    ("metoprolol", "metoprolol", "Cardiovascular", "tablet", [(25, "mg"), (50, "mg")], False, True, "none"),
    ("furosemide", "furosemide", "Cardiovascular", "injection", [(20, "mg"), (40, "mg")], False, True, "none"),
    ("heparin", "heparin", "Anticoagulant", "injection", [(5000, "IU")], False, True, "none"),
    ("enoxaparin", "enoxaparin", "Anticoagulant", "injection", [(40, "mg"), (80, "mg")], False, True, "none"),
    ("warfarin", "warfarin", "Anticoagulant", "tablet", [(5, "mg")], False, True, "none"),
    ("epinephrine", "epinephrine", "Emergency", "injection", [(1, "mg")], False, True, "none"),
    ("sodium bicarbonate", "sodium bicarbonate", "Emergency", "injection", [(840, "mg")], False, True, "none"),
    ("potassium chloride", "potassium chloride", "Emergency", "injection", [(2000, "mg")], False, True, "none"),
    ("lidocaine", "lidocaine", "Anesthetic", "injection", [(10, "mg"), (20, "mg")], False, True, "none"),
    ("propofol", "propofol", "Anesthetic", "injection", [(10, "mg")], False, True, "none"),
    ("fentanyl", "fentanyl", "Analgesic", "injection", [(50, "mcg")], False, True, "none"),
    ("morphine", "morphine", "Analgesic", "injection", [(10, "mg")], False, True, "none"),
    ("ibuprofen", "ibuprofen", "Analgesic", "tablet", [(200, "mg"), (400, "mg")], False, True, "none"),
    ("acetaminophen", "acetaminophen", "Analgesic", "tablet", [(500, "mg")], False, True, "none"),
    ("acetaminophen", "acetaminophen", "Analgesic", "oral_suspension", [(160, "mg")], False, True, "respiratory"),
    ("ondansetron", "ondansetron", "Antiemetic", "injection", [(2, "mg"), (4, "mg")], False, True, "none"),
    ("cisplatin", "cisplatin", "Oncology", "injection", [(50, "mg")], False, True, "none"),
    ("carboplatin", "carboplatin", "Oncology", "injection", [(150, "mg"), (450, "mg")], False, True, "none"),
    ("methotrexate", "methotrexate", "Oncology", "injection", [(25, "mg")], False, True, "none"),
    ("fluorouracil", "fluorouracil", "Oncology", "injection", [(500, "mg")], False, True, "none"),
    ("trastuzumab", "trastuzumab", "Oncology", "injection", [(150, "mg")], True, True, "none"),
    ("adalimumab", "adalimumab", "Immunology", "injection", [(40, "mg")], True, False, "none"),
    ("levothyroxine", "levothyroxine", "Endocrine", "tablet", [(50, "mcg"), (100, "mcg")], False, True, "none"),
    ("sertraline", "sertraline", "CNS", "tablet", [(50, "mg"), (100, "mg")], False, False, "none"),
    ("levetiracetam", "levetiracetam", "CNS", "tablet", [(500, "mg")], False, True, "none"),
    ("methylphenidate", "methylphenidate", "CNS", "tablet", [(10, "mg"), (20, "mg")], False, False, "none"),
    ("influenza vaccine", "influenza vaccine antigen", "Vaccine", "injection", [(15, "mcg")], True, True, "flu"),
    ("hepatitis b vaccine", "hepatitis b surface antigen", "Vaccine", "injection", [(20, "mcg")], True, True, "none"),
]
IU_MG = {"insulin glargine": 0.0364, "insulin lispro": 0.0347, "heparin": 0.0067}
FORM_UNIT_MULT = {"tablet": 1, "capsule": 1, "injection": 1, "oral_suspension": 20, "inhaler": 200}  # 100 mL bottle = 20 x 5 mL; 200 actuations
FORM_LABEL = {"tablet": "tablet", "capsule": "capsule", "injection": "injection vial",
              "oral_suspension": "per 5 mL oral suspension", "inhaler": "per actuation inhaler"}
PACK = {  # pack_size, unit name, pack description
    "tablet": (30, "tablet", "bottle of 30 tablets"),
    "capsule": (30, "capsule", "blister pack of 30 capsules"),
    "injection": (10, "vial", "carton of 10 vials"),
    "oral_suspension": (1, "bottle", "bottle of 100 mL"),
    "inhaler": (1, "inhaler", "inhaler of 200 doses"),
}
BATCH_UNITS = {"tablet": 200_000, "capsule": 150_000, "injection": 20_000, "oral_suspension": 10_000, "inhaler": 10_000}
YIELD = {"tablet": 0.98, "capsule": 0.98, "injection": 0.95, "oral_suspension": 0.97, "inhaler": 0.96}
UNIT_PRICE = {  # selling price per unit (tablet / vial / bottle / inhaler), USD
    "Antibiotic": 0.9, "Antiviral": 3.5, "Respiratory": 1.5, "Corticosteroid": 0.4, "Antidiabetic": 1.2,
    "Cardiovascular": 0.25, "Anticoagulant": 5.0, "Emergency": 8.0, "Anesthetic": 6.0, "Analgesic": 0.4,
    "Antiemetic": 4.0, "Oncology": 80.0, "Immunology": 900.0, "Endocrine": 0.3, "CNS": 0.8, "Vaccine": 18.0,
}
FORM_PRICE_MULT = {"tablet": 1, "capsule": 1, "injection": 4, "oral_suspension": 6, "inhaler": 25}
DEMAND_PACKS = {"tablet": 700, "capsule": 550, "injection": 220, "oral_suspension": 350, "inhaler": 250}  # base weekly packs per DC
SHELF = {"tablet": 36, "capsule": 36, "injection": 24, "oral_suspension": 18, "inhaler": 24}
BIOLOGIC_APIS = {"insulin glargine", "insulin lispro", "semaglutide", "trastuzumab", "adalimumab",
                 "influenza vaccine antigen", "hepatitis b surface antigen", "heparin", "enoxaparin"}

med_rows = []
for gname, api, cls, form, strengths, cold, essential, season in DRUGS:
    for v, uom in strengths:
        base_mg = v if uom == "mg" else (v / 1000 if uom == "mcg" else v * IU_MG[api])
        pack_size, unit_name, pack_desc = PACK[form]
        batch_units = 5_000 if (form == "injection" and (api in BIOLOGIC_APIS or cls == "Oncology")) else BATCH_UNITS[form]
        unit_price = UNIT_PRICE[cls] * (FORM_PRICE_MULT[form] if cls not in ("Immunology", "Oncology") else 1)
        shelf = 12 if cls == "Vaccine" else (18 if cold else SHELF[form])
        med_rows.append(dict(
            medicine_id=f"MED-{len(med_rows) + 1:04d}",
            medicine_name=f"{gname.title()} {v:g} {uom} {FORM_LABEL[form]}",
            generic_name=gname, api_name=api, therapeutic_class=cls, dosage_form=form,
            strength_value=float(v), strength_uom=uom, api_mg_per_unit=round(base_mg * FORM_UNIT_MULT[form], 6),
            unit_of_issue=unit_name, pack_size=pack_size, pack_description=pack_desc,
            batch_size_units=batch_units, batch_size_packs=batch_units // pack_size, process_yield_pct=YIELD[form] * 100,
            cold_chain=cold, storage_condition="2-8 C" if cold else "15-25 C", essential_medicine=essential,
            seasonality=season, shelf_life_months=shelf,
            selling_price_usd_per_pack=round(float(unit_price * pack_size * (1 + 0.3 * rng.random())), 2),
        ))
medicines = pd.DataFrame(med_rows)
med_idx = medicines.set_index("medicine_id")

# COMMAND ----------

# MAGIC %md ## Ingredients and recipes (qty per batch, with units)

# COMMAND ----------

# (name, qty, uom, basis)  basis = per unit (tablet/vial/...) or per pack
EXCIPIENTS = {
    "tablet": [("microcrystalline cellulose", 120, "mg", "unit"), ("lactose monohydrate", 80, "mg", "unit"),
               ("magnesium stearate", 3, "mg", "unit"), ("croscarmellose sodium", 10, "mg", "unit"),
               ("hypromellose film coating", 12, "mg", "unit"), ("HDPE bottle 60 cc", 1, "each", "pack"),
               ("printed carton", 1, "each", "pack")],
    "capsule": [("hard gelatin capsule shell", 1, "each", "unit"), ("lactose monohydrate", 60, "mg", "unit"),
                ("magnesium stearate", 2, "mg", "unit"), ("aluminum blister foil", 3, "each", "pack"),
                ("printed carton", 1, "each", "pack")],
    "injection": [("water for injection", 10, "mL", "unit"), ("sodium chloride", 9, "mg", "unit"),
                  ("type I glass vial 10 mL", 1, "each", "unit"), ("bromobutyl rubber stopper", 1, "each", "unit"),
                  ("aluminum flip-off seal", 1, "each", "unit"), ("printed carton", 1, "each", "pack")],
    "oral_suspension": [("sucrose", 30_000, "mg", "unit"), ("xanthan gum", 300, "mg", "unit"),
                        ("sodium benzoate", 100, "mg", "unit"), ("purified water", 70, "mL", "unit"),
                        ("HDPE bottle 150 mL", 1, "each", "unit"), ("printed carton", 1, "each", "pack")],
    "inhaler": [("HFA-134a propellant", 12_000, "mg", "unit"), ("aluminum canister", 1, "each", "unit"),
                ("metered-dose valve", 1, "each", "unit"), ("plastic actuator", 1, "each", "unit"),
                ("printed carton", 1, "each", "pack")],
}
IN_HOUSE = {"water for injection", "purified water"}
PACKAGING_UOM_EACH = {"HDPE bottle 60 cc", "printed carton", "hard gelatin capsule shell", "aluminum blister foil",
                      "type I glass vial 10 mL", "bromobutyl rubber stopper", "aluminum flip-off seal",
                      "HDPE bottle 150 mL", "aluminum canister", "metered-dose valve", "plastic actuator"}
LABILE_ANTIBIOTICS = {"amoxicillin", "azithromycin", "cefazolin", "ceftriaxone", "doxycycline", "vancomycin"}
UOM_TO_BASE = {"mg": ("kg", 1e-6), "mL": ("L", 1e-3), "each": ("each", 1)}

ing_rows = []
for api in sorted(set(medicines.api_name)):
    if api in BIOLOGIC_APIS:
        dating, m, storage = "expiry", int(rng.choice([12, 18, 24])), "2-8 C"
    elif api in LABILE_ANTIBIOTICS:
        dating, m, storage = "expiry", int(rng.choice([24, 36])), "15-25 C"
    else:
        dating, m, storage = "retest", int(rng.choice([24, 36])), "15-25 C"
    ing_rows.append(dict(ingredient_name=api, ingredient_type="API", base_uom="kg", dating_type=dating,
                         retest_or_shelf_months=m, storage_condition=storage, sourced_in_house=False))
for name in sorted({e for lst in EXCIPIENTS.values() for e, *_ in lst}):
    is_pack = name in PACKAGING_UOM_EACH and name != "hard gelatin capsule shell"
    base_uom = UOM_TO_BASE[[u for lst in EXCIPIENTS.values() for e, _, u, _ in lst if e == name][0]][0]
    if name in IN_HOUSE:
        dating, m = "none", None
    elif is_pack:
        dating, m = "none", None
    else:
        dating, m = "retest", int(rng.choice([24, 36, 48, 60]))
    ing_rows.append(dict(ingredient_name=name, ingredient_type="packaging" if is_pack else "excipient", base_uom=base_uom,
                         dating_type=dating, retest_or_shelf_months=m, storage_condition="15-25 C",
                         sourced_in_house=name in IN_HOUSE))
ingredients = pd.DataFrame(ing_rows)
ingredients.insert(0, "ingredient_id", [f"ING-{i + 1:04d}" for i in range(len(ingredients))])
ING_ID = dict(zip(ingredients.ingredient_name, ingredients.ingredient_id))
ing_idx = ingredients.set_index("ingredient_id")

rec_rows = []
for m in medicines.itertuples():
    units, packs, y = m.batch_size_units, m.batch_size_packs, m.process_yield_pct / 100
    api_kg = m.api_mg_per_unit * units * 1e-6 / y * 1.02  # 2% overage
    rec_rows.append(dict(medicine_id=m.medicine_id, ingredient_id=ING_ID[m.api_name], component_role="active",
                         qty_per_unit=m.api_mg_per_unit, qty_per_unit_uom="mg", qty_per_batch=round(api_kg, 6),
                         qty_uom="kg", batch_size_units=units, batch_size_packs=packs, scrap_pct=round((1 - y) * 100, 1)))
    for name, q, uom, basis in EXCIPIENTS[m.dosage_form]:
        base_uom, f = UOM_TO_BASE[uom]
        n = units if basis == "unit" else packs
        rec_rows.append(dict(medicine_id=m.medicine_id, ingredient_id=ING_ID[name],
                             component_role=ing_idx.loc[ING_ID[name]].ingredient_type, qty_per_unit=float(q),
                             qty_per_unit_uom=f"{uom}/{'unit' if basis == 'unit' else 'pack'}",
                             qty_per_batch=round(q * n * f / y, 4 if base_uom != "each" else 0), qty_uom=base_uom,
                             batch_size_units=units, batch_size_packs=packs, scrap_pct=round((1 - y) * 100, 1)))
recipe = pd.DataFrame(rec_rows)
purchased_ids = set(ingredients[~ingredients.sourced_in_house].ingredient_id)
recipe_purchased = recipe[recipe.ingredient_id.isin(purchased_ids)]
RECIPE = {mid: list(zip(g.ingredient_id, g.qty_per_batch)) for mid, g in recipe_purchased.groupby("medicine_id")}

# COMMAND ----------

# MAGIC %md ## Suppliers (with lead-time stages and distance to plant)

# COMMAND ----------

COUNTRIES = {
    # country: (share, risk, customs_days, sea_transit, air_transit, road_transit, [(city, lat, lon)])
    "India": (0.34, 0.45, 6, 32, 5, None, [("Hyderabad", 17.385, 78.4867), ("Ahmedabad", 23.0225, 72.5714), ("Visakhapatnam", 17.6868, 83.2185)]),
    "China": (0.26, 0.55, 6, 30, 5, None, [("Shijiazhuang", 38.0428, 114.5149), ("Taizhou", 28.6564, 121.4208), ("Wuhan", 30.5928, 114.3055)]),
    "USA": (0.10, 0.15, 0, None, 2, 4, [("Barceloneta, PR", 18.4505, -66.5385), ("Raleigh, NC", 35.7796, -78.6382)]),
    "Germany": (0.08, 0.15, 3, 18, 4, None, [("Ludwigshafen", 49.4774, 8.4452), ("Frankfurt", 50.1109, 8.6821)]),
    "Italy": (0.07, 0.20, 3, 20, 4, None, [("Milan", 45.4642, 9.19)]),
    "Ireland": (0.06, 0.15, 3, 16, 3, None, [("Cork", 51.8985, -8.4756)]),
    "Switzerland": (0.05, 0.10, 3, 18, 4, None, [("Basel", 47.5596, 7.5886)]),
    "Japan": (0.04, 0.25, 4, 24, 4, None, [("Osaka", 34.6937, 135.5023)]),
}
PRICE_FACTOR = {"India": 0.90, "China": 0.85, "USA": 1.50, "Germany": 1.30, "Italy": 1.25, "Ireland": 1.30,
                "Switzerland": 1.45, "Japan": 1.40}
PREFIX = ["Aurora", "Zenith", "Helix", "Meridian", "Crescent", "Lotus", "Vertex", "Sapphire", "Orion", "Nimbus",
          "Kestrel", "Cobalt", "Juniper", "Solace", "Atlas", "Banyan", "Cedar", "Delta", "Ember", "Fable"]
CATEGORY_SUFFIX = {"API": ["Pharma Ltd", "Fine Chemicals", "Drug Substances", "Life Sciences", "Biologics"],
                   "excipient": ["Chem Co", "Ingredients Inc"], "packaging": ["Packaging Co", "Pack Solutions"]}
CATEGORY_COUNT = {"API": 36, "excipient": 14, "packaging": 10}

countries = list(COUNTRIES)
shares = np.array([COUNTRIES[c][0] for c in countries])
sup_rows, used = [], set()
for cat, n in CATEGORY_COUNT.items():
    for _ in range(n):
        c = countries[rng.choice(len(countries), p=shares / shares.sum())]
        city, lat, lon = COUNTRIES[c][6][rng.integers(len(COUNTRIES[c][6]))]
        while True:
            name = f"{PREFIX[rng.integers(len(PREFIX))]} {CATEGORY_SUFFIX[cat][rng.integers(len(CATEGORY_SUFFIX[cat]))]}"
            if name not in used:
                used.add(name)
                break
        lat, lon = lat + rng.normal(0, 0.05), lon + rng.normal(0, 0.05)
        sup_rows.append(dict(
            supplier_id=f"SUP-{len(sup_rows) + 1:03d}", supplier_name=name, supplier_category=cat, country=c, city=city,
            latitude=round(lat, 4), longitude=round(lon, 4),
            distance_to_plant_km=round(haversine_km(lat, lon, PLANT_LAT, PLANT_LON)),
            supplier_tier=1 if rng.random() < 0.6 else 2,
            certification=str(rng.choice(["US-FDA cGMP", "EU-GMP", "WHO-GMP"], p=[0.5, 0.3, 0.2])),
            on_time_reliability=round(float(np.clip(rng.normal(0.88, 0.06), 0.65, 0.99)), 3),
            quality_reject_rate=round(float(np.clip(rng.lognormal(np.log(0.02), 0.6), 0.003, 0.12)), 4),
            avg_lot_age_at_ship_days=int(rng.integers(30, 160)),
            order_processing_days=int(rng.integers(7, 28)),
            customs_days=COUNTRIES[c][2], country_risk=COUNTRIES[c][1],
        ))
suppliers = pd.DataFrame(sup_rows)
sup_idx = suppliers.set_index("supplier_id")

# COMMAND ----------

# MAGIC %md ## Approved supplier list: price, MOQ, pack multiple, lead-time stages

# COMMAND ----------

API_PRICE = {  # USD per kg (pharma grade), indicative
    "amoxicillin": 45, "azithromycin": 160, "cefazolin": 140, "ceftriaxone": 180, "doxycycline": 120,
    "ciprofloxacin": 60, "vancomycin": 900, "oseltamivir": 1200, "acyclovir": 150, "albuterol": 4000,
    "montelukast": 1500, "prednisone": 400, "dexamethasone": 2500, "methylprednisolone": 3000,
    "insulin glargine": 180_000, "insulin lispro": 160_000, "metformin": 8, "glipizide": 600, "semaglutide": 900_000,
    "atorvastatin": 300, "lisinopril": 250, "amlodipine": 350, "metoprolol": 90, "furosemide": 110, "heparin": 30_000,
    "enoxaparin": 22_000, "warfarin": 900, "epinephrine": 20_000, "sodium bicarbonate": 3, "potassium chloride": 4,
    "lidocaine": 150, "propofol": 400, "fentanyl": 60_000, "morphine": 8_000, "ibuprofen": 12, "acetaminophen": 6,
    "ondansetron": 2_500, "cisplatin": 25_000, "carboplatin": 15_000, "methotrexate": 8_000, "fluorouracil": 600,
    "trastuzumab": 2_000_000, "adalimumab": 1_500_000, "levothyroxine": 20_000, "sertraline": 700,
    "levetiracetam": 90, "methylphenidate": 3_000, "influenza vaccine antigen": 5_000_000,
    "hepatitis b surface antigen": 4_000_000,
}
EXC_PRICE = {  # USD per kg or per each
    "microcrystalline cellulose": 6, "lactose monohydrate": 4, "magnesium stearate": 9, "croscarmellose sodium": 15,
    "hypromellose film coating": 25, "sodium chloride": 2, "sucrose": 1.5, "xanthan gum": 18, "sodium benzoate": 5,
    "HFA-134a propellant": 40, "hard gelatin capsule shell": 0.004, "HDPE bottle 60 cc": 0.12, "printed carton": 0.05,
    "aluminum blister foil": 0.03, "type I glass vial 10 mL": 0.18, "bromobutyl rubber stopper": 0.04,
    "aluminum flip-off seal": 0.02, "HDPE bottle 150 mL": 0.16, "aluminum canister": 0.9, "metered-dose valve": 1.2,
    "plastic actuator": 0.35,
}
QC_DAYS = {"API": 12, "excipient": 6, "packaging": 3}

pools = {cat: suppliers[suppliers.supplier_category == cat].supplier_id.tolist() for cat in CATEGORY_COUNT}
asia_api = suppliers[(suppliers.supplier_category == "API") & suppliers.country.isin(["India", "China"])].supplier_id.tolist()
west_api = suppliers[(suppliers.supplier_category == "API") & ~suppliers.country.isin(["India", "China"])].supplier_id.tolist()

asl_rows = []
for ing in ingredients[~ingredients.sourced_in_house].itertuples():
    t = ing.ingredient_type
    if t == "API":
        k = int(rng.choice([1, 2, 3], p=[0.35, 0.45, 0.20]))
        pool = west_api if ing.ingredient_name in BIOLOGIC_APIS else (asia_api if rng.random() < 0.75 else pools["API"])
        base_price = API_PRICE[ing.ingredient_name]
    else:
        k = int(rng.choice([2, 3]))
        pool = pools[t]
        base_price = EXC_PRICE[ing.ingredient_name]
    chosen = rng.choice(pool, size=min(k, len(pool)), replace=False)
    for j, sid in enumerate(chosen):
        s = sup_idx.loc[sid]
        c = COUNTRIES[s.country]
        if s.country == "USA":
            mode, transit = "road", c[5]
        elif ing.ingredient_name in BIOLOGIC_APIS or (t == "API" and s.country not in ("India", "China")):
            mode, transit = "air", c[4]
        else:
            mode, transit = "sea", c[3]
        qc = 21 if ing.ingredient_name in BIOLOGIC_APIS else QC_DAYS[t]
        proc = int(max(3, s.order_processing_days + rng.integers(-3, 6)))
        price = base_price * PRICE_FACTOR[s.country] * rng.lognormal(0, 0.08)
        if ing.base_uom == "each":
            moq, mult = (500_000, 100_000) if "capsule" in ing.ingredient_name else (20_000, 5_000)
        elif t == "API":
            moq, mult = (0.5, 0.1) if base_price > 100_000 else ((2, 1) if base_price > 5_000 else (25, 25))
        else:
            moq, mult = (500, 50) if "HFA" in ing.ingredient_name else (200, 25)
        asl_rows.append(dict(
            supplier_id=sid, ingredient_id=ing.ingredient_id, is_primary=(j == 0), currency="USD",
            price_uom=ing.base_uom, base_price_usd=round(float(price), 4), moq_qty=moq, order_multiple_qty=mult,
            qty_uom=ing.base_uom, transport_mode=mode, order_processing_days=proc, transit_days=int(transit),
            customs_days=int(s.customs_days), qc_release_days=qc,
            quoted_lead_time_days=int(proc + transit + s.customs_days + qc), contract_start_date=START - timedelta(days=int(rng.integers(90, 900))),
        ))
asl = pd.DataFrame(asl_rows)
asl["is_single_source"] = asl.ingredient_id.map(asl.groupby("ingredient_id").supplier_id.nunique()).eq(1)
ASL = {ing: [r._asdict() for r in g.sort_values("is_primary", ascending=False).itertuples(index=False)]
       for ing, g in asl.groupby("ingredient_id")}
ASL_KEY = {(r["supplier_id"], r["ingredient_id"]): r for rows in ASL.values() for r in rows}

# COMMAND ----------

# MAGIC %md ## Disruption events (history + planted current crises)

# COMMAND ----------

EVENT_TYPES = {
    # type: (scope, duration range days, capacity_reduction, extra_delay range days, price surcharge range)
    "plant_shutdown": ("supplier", (21, 90), 1.0, (0, 0), (0.15, 0.35)),
    "fda_warning_letter": ("supplier", (60, 150), 0.5, (7, 21), (0.05, 0.15)),
    "quality_recall": ("supplier", (14, 45), 0.3, (5, 14), (0.0, 0.05)),
    "port_congestion": ("country", (14, 35), 0.0, (10, 25), (0.0, 0.05)),
    "export_restriction": ("country", (30, 75), 0.6, (15, 30), (0.10, 0.30)),
    "natural_disaster": ("country", (10, 40), 0.7, (10, 20), (0.05, 0.20)),
}
ev_rows = []


def add_event(etype, start_day, target=None):
    scope, (dmin, dmax), cap, (xmin, xmax), (smin, smax) = EVENT_TYPES[etype]
    if target is None:
        if scope == "supplier":
            target = suppliers.supplier_id.iloc[rng.integers(len(suppliers))]
        else:
            target = str(rng.choice(["India", "China"] if etype == "export_restriction" else ["India", "China", "USA", "Japan"]))
    start = START + timedelta(days=int(start_day))
    dur = int(rng.integers(dmin, dmax + 1))
    ev_rows.append(dict(
        event_id=f"EVT-{len(ev_rows) + 1:03d}", event_type=etype, scope=scope,
        supplier_id=target if scope == "supplier" else None,
        country=target if scope == "country" else sup_idx.loc[target].country,
        start_date=start, end_date=start + timedelta(days=dur), capacity_reduction=cap,
        extra_delay_days=int(rng.integers(xmin, xmax + 1)), price_surcharge_pct=round(float(rng.uniform(smin, smax)) * 100, 1),
        severity="high" if cap >= 0.6 or dur > 60 else "medium",
    ))


for _ in range(22):
    add_event(str(rng.choice(list(EVENT_TYPES), p=[0.15, 0.15, 0.2, 0.25, 0.1, 0.15])), rng.integers(0, 7 * (N_WEEKS - 10)))
prim_api = asl[asl.is_primary & asl.ingredient_id.isin(ingredients[ingredients.ingredient_type == "API"].ingredient_id)]
busiest = prim_api.supplier_id.value_counts().index
vial_sup = asl[asl.is_primary & (asl.ingredient_id == ING_ID["type I glass vial 10 mL"])].supplier_id.iloc[0]
add_event("plant_shutdown", 7 * (N_WEEKS - 8), busiest[0])          # current: biggest API supplier down
add_event("fda_warning_letter", 7 * (N_WEEKS - 12), busiest[1])     # current: second API supplier restricted
add_event("export_restriction", 7 * (N_WEEKS - 6), "India")          # current: India export restriction
add_event("quality_recall", 7 * (N_WEEKS - 4), vial_sup)            # current: glass vial supplier (hits all injectables)
events = pd.DataFrame(ev_rows)
EV = events.to_dict("records")


def active_events(supplier_id, country, d):
    return [e for e in EV if e["start_date"] <= d <= e["end_date"] and
            (e["supplier_id"] == supplier_id or (e["scope"] == "country" and e["country"] == country))]

# COMMAND ----------

# MAGIC %md ## Supplier price history (quarterly contract prices + annual increases + disruption surcharges)

# COMMAND ----------

price_rows = []
PRICE = defaultdict(list)  # (sup, ing) -> [(from, to, price)]
month_starts = []
d = date(START.year, START.month, 1)
while d <= END:
    month_starts.append(d)
    d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
for a in asl_rows:
    sid, ing = a["supplier_id"], a["ingredient_id"]
    country = sup_idx.loc[sid].country
    contract = a["base_price_usd"]
    seg = None
    for i, ms in enumerate(month_starts):
        me = (month_starts[i + 1] - timedelta(days=1)) if i + 1 < len(month_starts) else END
        reason = None
        if ms.month == 1 and i > 0:
            contract *= 1 + rng.uniform(0.01, 0.06)
            reason = "annual contract increase"
        elif ms.month in (4, 7, 10):
            contract *= 1 + rng.normal(0, 0.015)
            reason = "quarterly price review"
        ev = active_events(sid, country, ms + timedelta(days=14))
        sur = max([e["price_surcharge_pct"] for e in ev], default=0.0)
        price = round(contract * (1 + sur / 100), 4)
        if sur > 0:
            reason = f"disruption surcharge ({ev[0]['event_type']})"
        if seg and seg["unit_price_usd"] == price:
            seg["valid_to"] = me
        else:
            if seg:
                price_rows.append(seg)
            seg = dict(supplier_id=sid, ingredient_id=ing, valid_from=ms, valid_to=me, unit_price_usd=price,
                       price_uom=a["price_uom"], currency="USD", change_reason=reason or "contract price")
    price_rows.append(seg)
price_history = pd.DataFrame(price_rows)
for r in price_rows:
    PRICE[(r["supplier_id"], r["ingredient_id"])].append((r["valid_from"], r["valid_to"], r["unit_price_usd"]))
asl["current_price_usd"] = [PRICE[(r.supplier_id, r.ingredient_id)][-1][2] for r in asl.itertuples()]


def price_at(sid, ing, d):
    for f, t, p in PRICE[(sid, ing)]:
        if f <= d <= t:
            return p
    return PRICE[(sid, ing)][-1][2]

# COMMAND ----------

# MAGIC %md ## Demand curves and planning parameters

# COMMAND ----------

woy = np.array([w.isocalendar()[1] for w in WEEKS])
season_curve = {
    "none": np.ones(N_WEEKS),
    "respiratory": 1 + 0.35 * np.cos(2 * np.pi * (woy - 3) / 52),
    "flu": 1 + 0.9 * np.clip(np.cos(2 * np.pi * (woy - 4) / 52), 0, None),
}
outbreak = np.ones(N_WEEKS)
outbreak[46:53] *= 1.7   # winter respiratory surge (year 1)
outbreak[97:103] *= 1.5  # current flu wave (year 2)

# Slow movers: low demand vs a full batch -> stock sits long enough to expire (realistic write-offs)
SLOW_MOVERS = set(medicines[medicines.dosage_form.isin(["oral_suspension", "inhaler"])].medicine_id.sample(3, random_state=SEED))
medicines["slow_mover"] = medicines.medicine_id.isin(SLOW_MOVERS)
med_idx = medicines.set_index("medicine_id")

DEMAND, NET_AVG, DC_AVG = {}, {}, {}
for m in medicines.itertuples():
    base = DEMAND_PACKS[m.dosage_form] * rng.lognormal(0, 0.5) * (0.05 if m.slow_mover else 1)
    trend = 1 + rng.normal(0, 0.08) * np.arange(N_WEEKS) / N_WEEKS
    curve = season_curve[m.seasonality] * (outbreak if m.seasonality != "none" else 1) * trend
    NET_AVG[m.medicine_id] = base * TOTAL_SHARE
    for dc in DCS.facility_id:
        DC_AVG[(m.medicine_id, dc)] = base * SHARE[dc]
        DEMAND[(m.medicine_id, dc)] = np.maximum(0, base * SHARE[dc] * curve * rng.lognormal(0, 0.12, N_WEEKS)).round()

# Planned weekly raw-material need per ingredient (forecast x recipe)
WEEKLY_NEED, MAX_BATCH_NEED = defaultdict(float), defaultdict(float)
for mid, comps in RECIPE.items():
    batches_per_week = NET_AVG[mid] / med_idx.loc[mid].batch_size_packs
    for ing, q in comps:
        WEEKLY_NEED[ing] += batches_per_week * q
        MAX_BATCH_NEED[ing] = max(MAX_BATCH_NEED[ing], q)
SAFETY_WEEKS = 6

# COMMAND ----------

# MAGIC %md ## Simulation state + initial stock

# COMMAND ----------

rm_lots = defaultdict(list)        # ingredient -> list of lot dicts
fg = defaultdict(list)             # (location, medicine) -> list of lot dicts
fg_rec = {}                        # (fg_lot_id, location) -> lifecycle record
transit = defaultdict(list)        # week -> [(dc, lot)]
in_transit_qty = defaultdict(float)
in_prod = defaultdict(list)        # week -> [batch]
in_prod_qty = defaultdict(float)
pending_receipts = defaultdict(list)
open_po_qty = defaultdict(float)
counters = defaultdict(int)


def next_id(prefix, width=6):
    counters[prefix] += 1
    return f"{prefix}-{counters[prefix]:0{width}d}"


def date_limit(lot):
    if lot["dating_type"] == "expiry":
        return lot["expiry_date"]
    if lot["dating_type"] == "retest":
        return lot["retest_date"]
    return FAR


def make_rm_lot(ing, sid, mfg, received, release, qty, unit_cost, po_id=None, receipt_id=None, status="released"):
    i = ing_idx.loc[ing]
    lot = dict(rm_lot_id=next_id("RML"), ingredient_id=ing, supplier_id=sid, po_id=po_id, receipt_id=receipt_id,
               supplier_batch_no=f"{sid[-3:]}{rng.integers(10000, 99999)}", manufacture_date=mfg,
               received_date=received, release_date=release, dating_type=i.dating_type,
               retest_date=add_months(mfg, i.retest_or_shelf_months) if i.dating_type == "retest" else None,
               expiry_date=add_months(mfg, i.retest_or_shelf_months) if i.dating_type == "expiry" else None,
               qty_received=qty, qty_remaining=qty, qty_consumed=0.0, qty_expired=0.0, qty_uom=i.base_uom,
               unit_cost_usd=unit_cost, status=status, retested=False, expired_date=None)
    rm_lots[ing].append(lot)
    return lot


for ing in purchased_ids:
    prim = ASL[ing][0]
    total = max(WEEKLY_NEED[ing] * (prim["quoted_lead_time_days"] / 7 + 8), 4 * MAX_BATCH_NEED[ing])
    for k in range(3):
        rec = START - timedelta(days=int(rng.integers(10, 150)))
        mfg = rec - timedelta(days=int(rng.integers(30, 200)))
        make_rm_lot(ing, prim["supplier_id"], mfg, rec, rec + timedelta(days=prim["qc_release_days"]), total / 3,
                    prim["base_price_usd"])


def add_fg_lot(loc, mid, qty, mfg, lot_id=None, batch_id=None):
    exp = add_months(mfg, med_idx.loc[mid].shelf_life_months)
    lot_id = lot_id or next_id("FGL")
    lot = dict(fg_lot_id=lot_id, medicine_id=mid, manufacture_date=mfg, expiry_date=exp, qty=qty)
    fg[(loc, mid)].append(lot)
    key = (lot_id, loc)
    if key not in fg_rec:
        fg_rec[key] = dict(fg_lot_id=lot_id, facility_id=loc, medicine_id=mid, batch_id=batch_id, manufacture_date=mfg,
                           expiry_date=exp, qty_received=0.0, qty_out=0.0, qty_expired=0.0)
    fg_rec[key]["qty_received"] += qty
    return lot


for m in medicines.itertuples():
    shelf_days = m.shelf_life_months * 30.44
    add_fg_lot(PLANT, m.medicine_id, NET_AVG[m.medicine_id] * 2, START - timedelta(days=int(shelf_days * rng.uniform(0.05, 0.2))))
    for dc in DCS.facility_id:
        for frac in (0.5, 0.5):
            # ~15% of opening DC lots are short-dated (2-10% shelf life left) -> early write-offs
            age = rng.uniform(0.90, 0.98) if rng.random() < 0.15 else rng.uniform(0.1, 0.5)
            add_fg_lot(dc, m.medicine_id, DC_AVG[(m.medicine_id, dc)] * 4 * frac,
                       START - timedelta(days=int(shelf_days * age)))

# COMMAND ----------

# MAGIC %md ## Purchasing logic (lead time stages, partial deliveries, QC, price at order date)

# COMMAND ----------

po_rows, pol_rows, gr_rows, batch_rows, cons_rows = [], [], [], [], []


def choose_supplier(ing, d):
    opts = ASL[ing]
    prim = opts[0]
    ev = active_events(prim["supplier_id"], sup_idx.loc[prim["supplier_id"]].country, d)
    if any(e["event_type"] == "plant_shutdown" for e in ev) and len(opts) > 1 and rng.random() < 0.6:
        return opts[1]
    return prim


def place_po(ing, t, qty_needed):
    a = choose_supplier(ing, WEEKS[t])
    sid = a["supplier_id"]
    s = sup_idx.loc[sid]
    qty = round_up(max(a["moq_qty"], qty_needed), a["order_multiple_qty"])
    order_date = WEEKS[t] + timedelta(days=int(rng.integers(0, 5)))
    ev_o = active_events(sid, s.country, order_date)
    shut = [e for e in ev_o if e["event_type"] == "plant_shutdown"]
    wait = max([(e["end_date"] - order_date).days for e in shut], default=0)
    processing = max(1, int(round(a["order_processing_days"] * rng.lognormal(0, 0.08))))
    ship = order_date + timedelta(days=wait + processing)
    ev_s = [e for e in active_events(sid, s.country, ship) if e["event_type"] != "plant_shutdown"]
    fill = float(np.prod([1 - min(e["capacity_reduction"], 0.95) for e in ev_s])) if ev_s else 1.0
    extra = sum(e["extra_delay_days"] for e in ev_s)
    transit_d = max(1, int(round(a["transit_days"] * rng.normal(1, 0.03))))
    customs = a["customs_days"] + (int(rng.integers(0, 2)) if a["customs_days"] else 0)
    rel = 0 if rng.random() < s.on_time_reliability else int(rng.integers(3, 15))
    receipt = ship + timedelta(days=transit_d + customs + extra + rel)
    promised = order_date + timedelta(days=a["order_processing_days"] + a["transit_days"] + a["customs_days"])
    unit_price = price_at(sid, ing, order_date)
    po_id = next_id("PO")
    received = receipt <= END
    po_rows.append(dict(po_id=po_id, supplier_id=sid, order_date=order_date, promised_delivery_date=promised,
                        ship_date=ship if ship <= END else None, transport_mode=a["transport_mode"],
                        po_status="closed" if received else "open", currency="USD"))
    pol_rows.append(dict(po_id=po_id, line_no=1, ingredient_id=ing, qty_ordered=qty, qty_uom=a["qty_uom"],
                         unit_price_usd=unit_price, price_uom=a["price_uom"], line_value_usd=round(qty * unit_price, 2)))
    open_po_qty[ing] += qty
    delay = (receipt - promised).days
    reason = None
    if delay > 2:
        reason = ("plant_shutdown" if wait > 0 else (ev_s[0]["event_type"] if ev_s else
                  ("supplier_delay" if rel else "transit_variability")))
    qty_rec = round(qty * min(1.0, fill * rng.normal(0.995, 0.01)), 3 if a["qty_uom"] != "each" else 0)
    p_rej = s.quality_reject_rate * (6 if any(e["event_type"] in ("quality_recall", "fda_warning_letter") for e in ev_s) else 1)
    rejected = rng.random() < p_rej
    mfg = ship - timedelta(days=max(5, int(s.avg_lot_age_at_ship_days * rng.lognormal(0, 0.3))))
    pending_receipts[(receipt - START).days // 7].append(dict(
        po_id=po_id, ing=ing, sid=sid, qty_ordered=qty, qty_rec=qty_rec, rejected=rejected, receipt=receipt,
        release=receipt + timedelta(days=a["qc_release_days"]), mfg=mfg, unit_price=unit_price, delay=delay,
        reason=reason, promised=promised))


def process_receipt(r):
    open_po_qty[r["ing"]] -= r["qty_ordered"]
    rid = next_id("GR")
    lot = make_rm_lot(r["ing"], r["sid"], r["mfg"], r["receipt"], r["release"], 0.0 if r["rejected"] else r["qty_rec"],
                      r["unit_price"], r["po_id"], rid, status="rejected" if r["rejected"] else "quarantine")
    if r["rejected"]:
        lot["qty_received"] = r["qty_rec"]
    lim = date_limit(lot)
    life = (lim - lot["manufacture_date"]).days if lim != FAR else None
    gr_rows.append(dict(
        receipt_id=rid, po_id=r["po_id"], line_no=1, ingredient_id=r["ing"], supplier_id=r["sid"],
        receipt_date=r["receipt"], qty_received=r["qty_rec"], qty_accepted=0.0 if r["rejected"] else r["qty_rec"],
        qty_rejected=r["qty_rec"] if r["rejected"] else 0.0, qty_uom=ing_idx.loc[r["ing"]].base_uom,
        quality_result="rejected" if r["rejected"] else "accepted", rm_lot_id=lot["rm_lot_id"],
        release_date=r["release"], delay_days=r["delay"], delay_reason=r["reason"],
        remaining_shelf_life_pct=round(100 * (lim - r["receipt"]).days / life, 1) if life else None,
    ))
    return lot

# COMMAND ----------

# MAGIC %md ## Weekly simulation

# COMMAND ----------

def usable_rm(ing, d):
    return [l for l in rm_lots[ing] if l["status"] == "released" and l["qty_remaining"] > 1e-9
            and date_limit(l) > d + timedelta(days=30)]


def fg_usable(loc, mid, d, min_days=30):
    return [l for l in fg[(loc, mid)] if l["qty"] > 1e-9 and l["expiry_date"] > d + timedelta(days=min_days)]


def take_fefo(lots, qty):
    """Consume qty from lots in first-expiry-first-out order; returns [(lot, taken)]."""
    out = []
    for l in sorted(lots, key=lambda x: x.get("expiry_date") or date_limit(x)):
        if qty <= 1e-9:
            break
        avail = l["qty"] if "qty" in l else l["qty_remaining"]
        take = min(avail, qty)
        if "qty" in l:
            l["qty"] -= take
        else:
            l["qty_remaining"] -= take
            l["qty_consumed"] += take
        qty -= take
        out.append((l, take))
    return out


fg_snap, rm_snap = [], []
for t, wk in enumerate(WEEKS):
    wk_end = wk + timedelta(days=6)
    rm_expired, rm_rejected, fg_expired = defaultdict(float), defaultdict(float), defaultdict(float)

    # 1. raw material receipts, QC release, expiry / retest
    for r in pending_receipts.pop(t, []):
        lot = process_receipt(r)
        if lot["status"] == "rejected":
            rm_rejected[lot["ingredient_id"]] += lot["qty_received"]
    for ing in purchased_ids:
        for l in rm_lots[ing]:
            if l["status"] == "quarantine" and l["release_date"] <= wk_end:
                l["status"] = "released"
            if l["status"] in ("released", "quarantine") and l["qty_remaining"] > 1e-9:
                if l["dating_type"] == "expiry" and l["expiry_date"] <= wk_end:
                    rm_expired[ing] += l["qty_remaining"]
                    l.update(qty_expired=l["qty_remaining"], qty_remaining=0.0, status="expired", expired_date=l["expiry_date"])
                elif l["dating_type"] == "retest" and l["retest_date"] <= wk_end:
                    if not l["retested"] and rng.random() < 0.9:
                        l["retest_date"] = l["retest_date"] + timedelta(days=365)  # one extension, <= original period
                        l["retested"] = True
                    else:
                        rm_expired[ing] += l["qty_remaining"]
                        l.update(qty_expired=l["qty_remaining"], qty_remaining=0.0, status="expired", expired_date=l["retest_date"])

    # 2. finished batches land at plant; transfers land at DCs
    for b in in_prod.pop(t, []):
        add_fg_lot(PLANT, b["medicine_id"], b["packs"], b["mfg"], b["fg_lot_id"], b["batch_id"])
        in_prod_qty[b["medicine_id"]] -= b["packs"]
    for dc, lot in transit.pop(t, []):
        in_transit_qty[(dc, lot["medicine_id"])] -= lot["qty"]
        add_fg_lot(dc, lot["medicine_id"], lot["qty"], lot["manufacture_date"], lot["fg_lot_id"])

    # 3. finished goods expiry everywhere
    for (loc, mid), lots in fg.items():
        for l in lots:
            if l["qty"] > 1e-9 and l["expiry_date"] <= wk_end:
                fg_expired[(loc, mid)] += l["qty"]
                fg_rec[(l["fg_lot_id"], loc)]["qty_expired"] += l["qty"]
                l["qty"] = 0.0

    demand_w, fulfilled_w, plant_req, plant_ship = {}, {}, defaultdict(float), defaultdict(float)
    for m in medicines.itertuples():
        mid = m.medicine_id
        # 4. DC demand, FEFO
        for dc in DCS.facility_id:
            d = DEMAND[(mid, dc)][t]
            got = sum(q for _, q in take_fefo(fg_usable(dc, mid, wk, 0), d))
            demand_w[(dc, mid)], fulfilled_w[(dc, mid)] = d, got

        # 5. DC replenishment from plant (ship lots with > 60 days of life left)
        for dc in DCS.facility_id:
            avg = DC_AVG[(mid, dc)]
            pos = sum(l["qty"] for l in fg_usable(dc, mid, wk)) + in_transit_qty[(dc, mid)]
            if pos < avg * 3:
                req = avg * 5 - pos
                plant_req[mid] += req
                for l, q in take_fefo(fg_usable(PLANT, mid, wk, 60), req):
                    fg_rec[(l["fg_lot_id"], PLANT)]["qty_out"] += q
                    plant_ship[mid] += q
                    moved = dict(l, qty=q)
                    transit[t + 1].append((dc, moved))
                    in_transit_qty[(dc, mid)] += q

        # 6. production planning: batch only if every purchased ingredient is usable on hand
        net_pos = (sum(l["qty"] for l in fg_usable(PLANT, mid, wk)) + in_prod_qty[mid]
                   + sum(sum(l["qty"] for l in fg_usable(dc, mid, wk)) + in_transit_qty[(dc, mid)] for dc in DCS.facility_id))
        if net_pos < NET_AVG[mid] * 4:
            n = min(3, math.ceil((NET_AVG[mid] * 6 - net_pos) / m.batch_size_packs))
            for _ in range(n):
                missing = next((ing for ing, q in RECIPE[mid] if sum(l["qty_remaining"] for l in usable_rm(ing, wk)) < q), None)
                bid = next_id("BAT")
                start = wk + timedelta(days=int(rng.integers(0, 3)))
                if missing:
                    batch_rows.append(dict(batch_id=bid, medicine_id=mid, planned_start_date=start, actual_start_date=None,
                                           completion_date=None, batch_size_units=m.batch_size_units, packs_planned=m.batch_size_packs,
                                           packs_produced=0, batch_status="delayed_material_shortage",
                                           shortage_ingredient_id=missing, fg_lot_id=None))
                    break
                for ing, q in RECIPE[mid]:
                    for l, taken in take_fefo(usable_rm(ing, wk), q):
                        cons_rows.append(dict(batch_id=bid, rm_lot_id=l["rm_lot_id"], ingredient_id=ing,
                                              qty_consumed=round(taken, 6), qty_uom=l["qty_uom"], consumption_date=start))
                packs = round(m.batch_size_packs * float(np.clip(rng.normal(1, 0.01), 0.95, 1.02)))
                comp = start + timedelta(days=7)
                lot_id = next_id("FGL")
                batch_rows.append(dict(batch_id=bid, medicine_id=mid, planned_start_date=start, actual_start_date=start,
                                       completion_date=comp, batch_size_units=m.batch_size_units, packs_planned=m.batch_size_packs,
                                       packs_produced=packs, batch_status="completed" if t + 1 < N_WEEKS else "in_progress",
                                       shortage_ingredient_id=None, fg_lot_id=lot_id))
                in_prod[t + 1].append(dict(batch_id=bid, medicine_id=mid, packs=packs, mfg=comp, fg_lot_id=lot_id))
                in_prod_qty[mid] += packs

    # 7. raw material purchasing (reorder point on quoted lead time + 4 weeks safety)
    for ing in purchased_ids:
        need = WEEKLY_NEED[ing]
        if need <= 0:
            continue
        on_hand = sum(l["qty_remaining"] for l in rm_lots[ing] if l["status"] in ("released", "quarantine")
                      and date_limit(l) > wk + timedelta(days=30))
        rop = max(need * (ASL[ing][0]["quoted_lead_time_days"] / 7 + SAFETY_WEEKS), 3 * MAX_BATCH_NEED[ing])
        if on_hand + open_po_qty[ing] < rop:
            place_po(ing, t, max(need * 6, 2 * MAX_BATCH_NEED[ing]) + rop - on_hand - open_po_qty[ing])

    # 8. weekly snapshots
    for (loc, mid), lots in list(fg.items()):
        live = [l for l in lots if l["qty"] > 1e-9]
        on_hand = sum(l["qty"] for l in live)
        def exp_within(days):
            return sum(l["qty"] for l in live if l["expiry_date"] <= wk_end + timedelta(days=days))
        is_dc = loc != PLANT
        dem = demand_w.get((loc, mid), plant_req.get(mid, 0.0) if not is_dc else 0.0)
        ful = fulfilled_w.get((loc, mid), plant_ship.get(mid, 0.0) if not is_dc else 0.0)
        fg_snap.append((wk, mid, loc, round(on_hand), round(on_hand - exp_within(30)), round(exp_within(30)),
                        round(exp_within(60)), round(exp_within(90)), round(fg_expired[(loc, mid)]), round(dem),
                        round(ful), round(max(dem - ful, 0)), bool(is_dc and dem - ful > 0.5)))
    for ing in purchased_ids:
        lots = rm_lots[ing]
        rel = [l for l in lots if l["status"] == "released" and l["qty_remaining"] > 1e-9]
        def exp_within(days):
            return sum(l["qty_remaining"] for l in rel if date_limit(l) <= wk_end + timedelta(days=days))
        rm_snap.append((wk, ing, ing_idx.loc[ing].base_uom,
                        round(sum(l["qty_remaining"] for l in rel), 4),
                        round(sum(l["qty_remaining"] for l in lots if l["status"] == "quarantine"), 4),
                        round(sum(l["qty_remaining"] for l in usable_rm(ing, wk_end)), 4),
                        round(exp_within(30), 4), round(exp_within(60), 4), round(exp_within(90), 4),
                        round(rm_expired[ing], 4), round(rm_rejected[ing], 4), round(max(open_po_qty[ing], 0), 4),
                        round(WEEKLY_NEED[ing], 4), round(sum(l["qty_remaining"] * l["unit_cost_usd"] for l in rel), 2)))

# COMMAND ----------

# MAGIC %md ## Assemble tables

# COMMAND ----------

# DC sales outflow per lot = received - remaining - expired - shipped
for (lot_id, loc), r in fg_rec.items():
    remaining = sum(l["qty"] for l in fg[(loc, r["medicine_id"])] if l["fg_lot_id"] == lot_id)
    r["qty_on_hand"] = remaining
    if loc != PLANT:
        r["qty_out"] = max(r["qty_received"] - remaining - r["qty_expired"], 0.0)
    r["lot_status"] = ("expired" if r["qty_expired"] > 0 and remaining <= 1e-9 else
                       "depleted" if remaining <= 1e-9 else
                       "near_expiry" if r["expiry_date"] <= END + timedelta(days=90) else "available")
fg_lot = pd.DataFrame(fg_rec.values())
for c in ["qty_received", "qty_out", "qty_expired", "qty_on_hand"]:
    fg_lot[c] = fg_lot[c].round()
fg_lot["qty_uom"] = "pack"

rm_lot = pd.DataFrame([l for lots in rm_lots.values() for l in lots]).drop(columns=["retested"])
rm_lot["write_off_usd"] = (rm_lot.qty_expired * rm_lot.unit_cost_usd).round(2)
rm_lot.loc[(rm_lot.status == "released") & (rm_lot.qty_remaining <= 1e-9), "status"] = "consumed"

fg_inventory_weekly = pd.DataFrame(fg_snap, columns=[
    "week_start", "medicine_id", "facility_id", "on_hand_packs", "usable_packs", "expiring_30d_packs",
    "expiring_60d_packs", "expiring_90d_packs", "expired_packs", "demand_packs", "fulfilled_packs", "unmet_packs",
    "stockout_flag"])
rm_inventory_weekly = pd.DataFrame(rm_snap, columns=[
    "week_start", "ingredient_id", "qty_uom", "released_qty", "quarantine_qty", "usable_qty", "expiring_30d_qty",
    "expiring_60d_qty", "expiring_90d_qty", "expired_qty", "rejected_qty", "open_po_qty", "planned_weekly_need_qty",
    "inventory_value_usd"])
demand_weekly = fg_inventory_weekly[fg_inventory_weekly.facility_id != PLANT][["week_start", "medicine_id", "facility_id", "demand_packs"]]
goods_receipt = pd.DataFrame(gr_rows)
quality_events = pd.concat([
    goods_receipt[goods_receipt.quality_result == "rejected"].assign(event_type="lot_rejected", event_id=None)[
        ["supplier_id", "ingredient_id", "receipt_id", "event_type", "event_id", "receipt_date"]].rename(columns={"receipt_date": "event_date"}),
    events[events.event_type.isin(["quality_recall", "fda_warning_letter"])].assign(ingredient_id=None, receipt_id=None)[
        ["supplier_id", "ingredient_id", "receipt_id", "event_type", "event_id", "start_date"]].rename(columns={"start_date": "event_date"}),
], ignore_index=True)
quality_events.insert(0, "quality_event_id", [f"QE-{i + 1:04d}" for i in range(len(quality_events))])

TABLES = {
    "bronze_facility": facilities,
    "bronze_medicine": medicines,
    "bronze_ingredient": ingredients,
    "bronze_recipe": recipe,
    "bronze_supplier": suppliers,
    "bronze_approved_supplier_list": asl,
    "bronze_supplier_price_history": price_history,
    "bronze_disruption_events": events,
    "bronze_purchase_order": pd.DataFrame(po_rows),
    "bronze_po_line": pd.DataFrame(pol_rows),
    "bronze_goods_receipt": goods_receipt,
    "bronze_rm_lot": rm_lot,
    "bronze_rm_inventory_weekly": rm_inventory_weekly,
    "bronze_production_batch": pd.DataFrame(batch_rows),
    "bronze_batch_consumption": pd.DataFrame(cons_rows),
    "bronze_fg_lot": fg_lot,
    "bronze_fg_inventory_weekly": fg_inventory_weekly,
    "bronze_demand_weekly": demand_weekly,
    "bronze_quality_events": quality_events,
}
dc_inv = fg_inventory_weekly[fg_inventory_weekly.facility_id != PLANT]
print(f"POs {len(po_rows):,} | receipts {len(gr_rows):,} | batches {len(batch_rows):,} | "
      f"DC stockout rate {dc_inv.stockout_flag.mean():.1%} | RM expired lots {(rm_lot.status == 'expired').sum()}")

# COMMAND ----------

# MAGIC %md ## Write bronze tables

# COMMAND ----------

from pyspark.sql import functions as F


def to_spark(pdf: pd.DataFrame):
    pdf = pdf.copy().reset_index(drop=True)
    date_cols, cast = [], {}
    for c in pdf.columns:
        if pdf[c].dtype != object and str(pdf[c].dtype) not in ("str", "string"):
            continue
        vals = pdf[c].dropna()
        if len(vals) == 0:
            pdf[c] = pdf[c].astype("string")
        elif vals.map(lambda v: isinstance(v, date)).all():
            pdf[c] = pd.to_datetime(pdf[c])
            date_cols.append(c)
        elif vals.map(lambda v: isinstance(v, (bool, np.bool_))).all():
            pdf[c] = pdf[c].astype("boolean")
        elif vals.map(lambda v: isinstance(v, (int, float, np.integer, np.floating)) and not isinstance(v, bool)).all():
            pdf[c] = pd.to_numeric(pdf[c])
        else:
            pdf[c] = pdf[c].astype("string")
    sdf = spark.createDataFrame(pdf)
    for c in date_cols:
        sdf = sdf.withColumn(c, F.to_date(c))
    return sdf


for name, pdf in TABLES.items():
    to_spark(pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:34s} {len(pdf):>8,} rows")
