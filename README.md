# Supply Chain Disruption Prediction – Healthcare Edition

An early-warning and ordering tool for a pharma supply chain, built on Databricks for the Diggibyte AI Day hackathon.
It tells a planner **which medicines will run out in the next 4 weeks, where, why, and what to order from whom to
prevent it**.

> All data is synthetic but realistic: it proves the method, not a real company's position.

## At a glance

| | Today's result |
|---|---|
| Medicines at risk | 18 high, 10 medium, 55 low (83 medicines, 5 regional warehouses) |
| Ingredient orders | 14 urgent, 5 to place within 2 weeks, 5 to plan later |
| Suppliers | 6 high risk, 9 medium, 45 low |
| Example | Oseltamivir 75 mg capsule: 38% chance of running out, high risk in all 5 warehouses, 4 of 6 ingredients running short |
| Early warning | Catches 8 in 10 shortages, about 3 weeks ahead; beats simple rules in 11 of 12 test periods |

## The problem

Medicine shortages are usually found when the shelves are already empty. Active ingredients come mostly from India
and China, often from a single approved supplier. Orders take 2 to 3 months and often arrive later than promised.
Materials expire. And recipes, stock, orders and supplier records sit in separate systems, so nobody sees the whole
chain for one medicine.

## What it does

| Capability | Question it answers | How |
|---|---|---|
| Shortage early warning | Which medicines run out in which warehouse in the next 4 weeks, and why? | Machine learning |
| Supplier risk | Which suppliers put us at risk, and why? | Weighted business rules |
| Ordering plan | What to order, from whom, how much, by when, at what cost? | 12-week stock projection |
| Expiry risk | Which stock will pass its use-by date before we can use it? | Business rules |
| Disruption what-if | If a supplier stops for N days, which medicines run short? | Simulation |

## Dashboard

[Pharma Supply Chain Control Tower](https://diggibyte.databricks.com/dashboardsv3/01f1fb841a171ac9aee5bfc3bc27f221/published?o=7474644116043573)
(Diggibyte workspace login needed). Three pages, coloured red (act now), amber (watch) and green (OK):

| Page | For | Shows |
|---|---|---|
| Medicine 360 | A planner looking at one medicine | Risk per warehouse with reasons, recipe, weeks of stock per ingredient, batches and use-by dates, suppliers, recommended orders |
| Network overview | A supply chain lead | All medicines ranked by risk, risk by warehouse, medicines out of stock per week |
| Suppliers and planning | A buyer | Order list, supplier ranking and reasons, delivery times, stock that will expire unused |

<!-- Screenshots: add the files in docs/images/ (see docs/images/README.md), then remove this comment line and the one below.
![Medicine 360](docs/images/medicine-360.png)
![Network overview](docs/images/network-overview.png)
![Suppliers and planning](docs/images/suppliers-planning.png)
-->

## How it works

One serverless Databricks job, `pharma_scm_pipeline`, runs every step in about 10 minutes:

```mermaid
flowchart LR
    A[01 Public FDA data] --> C[03 Clean and link]
    B[02 Generate data] --> C
    C --> D[04 Supplier risk]
    C --> E[08 Model check]
    D --> F[05 Shortage risk]
    E --> F
    D --> G[07 Ordering plan]
    D --> H[06 What-if]
    F & G & H --> I[Dashboard]
```

### The prediction model

- **What it predicts:** for each medicine, warehouse and week, will it run out in the next 4 weeks (yes/no, with a
  probability)? About 43,000 rows of history.
- **Model:** scikit-learn gradient boosting (`HistGradientBoostingClassifier`) with isotonic calibration, so that
  "38%" really means about 38 in 100. Registered as `ankita_behera.pharma_scm.stockout_model@champion`.
- **Risk levels:** High at 14.7% or more (the threshold that catches 80% of shortages), Medium at half that.
- **Signals (29), using only what was known that week:** warehouse days of stock and expiring stock; demand level and
  trend; recent shortages; weeks of stock at the plant, across warehouses and per ingredient; delayed production
  batches; the active-ingredient supplier's on-time rate, delays, quality failures, promised delivery time and whether
  it is the only source; current disruptions; medicine profile (cold chain, essential, shelf life).
- **Strongest signals:** plant stock, warehouse days of stock, recent shortages, rising demand, active-ingredient
  supplier's on-time rate.
- **Why gradient boosting:** the data is a table of numbers and flags, where it usually beats other methods; it learns
  combined risks (low stock *and* a late supplier) on its own; it handles gaps in the data and trains in seconds.

### How the model was checked (`08_model_validation.py`)

Trained only on earlier weeks and asked to predict the next 4, repeated over 12 periods (Dec 2025 to Nov 2026), with a
4-week gap so no future data leaks in. It is compared with simple rules and only registered if it beats all of them.

| Measure | Model | Best simple rule |
|---|---|---|
| Ranking quality (PR-AUC) | 0.81 | 0.67 (logistic regression) |
| Of the top 20 warnings each week, real shortages | ~16 | ~13 |
| Shortage episodes flagged in advance | 9 in 10, ~3 weeks early | |

Known limits: slightly understates risk above about 30%; weaker for oral suspensions and pain relief medicines.

### Supplier risk score (`04_supplier_risk.py`)

Each factor is scaled 0–100 and weighted. High = 45 or more, Medium = 25 or more. The reasons are written in plain
words, for example "Only 36% of deliveries on time".

| Factor | Weight |
|---|---|
| Late deliveries (more than 2 days late) | 20% |
| Failed quality checks | 15% |
| Current problem (export ban, FDA warning letter, shutdown, recall) | 15% |
| Unpredictable delivery times | 10% |
| Slower than promised | 10% |
| Only supplier for ingredients | 10% |
| Country risk | 10% |
| Goods arrive with short shelf life | 5% |
| Price rises over 12 months | 5% |

### Ordering plan (`07_planning_mrp.py`)

Projects 12 weeks of stock per ingredient: forecast from the last 8 weeks of demand, usable stock used
first-expiry-first, open orders arriving at the supplier's **real** delivery time (9 in 10 arrive within it), and 2
weeks of safety stock. Picks a supplier on price 40%, risk 40%, delivery time 20%.

## Repository structure

```
databricks.yml                 Bundle settings: workspace profile, catalog, schema, warehouse
resources/
  pharma_scm.job.yml           The pipeline job and its task order
  pharma_scm.dashboard.yml     The dashboard resource
src/                           Databricks notebooks, run in order by the job
  00_setup.sql                 Schema and raw-data volume
  01_ingest_openfda.py         Optional public FDA shortage and recall data
  02_generate_synthetic.py     Synthetic raw data (seed 42)
  03_silver_gold.py            Cleaning, linking, weekly figures, model inputs, expiry risk
  04_supplier_risk.py          Supplier risk score
  05_model_stockout.py         Shortage risk per medicine and warehouse
  06_whatif.py                 Supplier outage what-if
  07_planning_mrp.py           12-week ordering plan
  08_model_validation.py       Model check and registration
  dashboards/                  Generated dashboard definition (do not edit by hand)
scripts/
  dashboard_queries.py         The dashboard's SQL queries
  build_dashboard.py           Builds the dashboard definition from the queries
  test_dashboard_queries.py    Runs every dashboard query against the warehouse
  download_openfda.py          Downloads public FDA data
docs/
  data-dictionary.md           Every table and column group
  images/                      Dashboard screenshots
```

## How to run

Needs the Databricks CLI with the `diggibyte` profile.

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run pharma_scm_pipeline -t dev
```

**Change the dashboard:** edit `scripts/dashboard_queries.py` or `scripts/build_dashboard.py`, then:

```powershell
python scripts/test_dashboard_queries.py
python scripts/build_dashboard.py
databricks bundle deploy -t dev
```

**Make a change from Databricks:** the repo is linked as a Git folder at
`/Workspace/Users/ankita.b@diggibyte.com/pharam_scm`. Edit and commit there, pull in VS Code, then deploy. The job
runs the deployed copy, not the Git folder.

**What-if for one supplier:** run `06_whatif` with `supplier_id=SUP-007` and `outage_days=45`.

**Optional public FDA data:** `python scripts/download_openfda.py`, then copy `data/raw/*.jsonl` to
`/Volumes/ankita_behera/pharma_scm/raw/openfda/`.

## Assumptions

- 1 plant (New Jersey), 5 regional warehouses, 83 medicines, 72 ingredients, 60 fictional suppliers.
- 104 weeks of history (2024-12-30 to 2026-12-27).
- US dollars, metric units. Costs are goods only; freight is not included.
- Use-by rules follow industry practice: active ingredients retested within 3 years, warehouses ship batches with more
  than 60 days left.

## Next steps

- A planner app on top of the dashboard: approve or change each recommended order, and run a live what-if.
- Ask the data questions in plain English.
- Replace the synthetic data with company data to measure real accuracy.
- Spread simulated shortages more evenly: today the Northwest warehouse is served last and holds most of them.
