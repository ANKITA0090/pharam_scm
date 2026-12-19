# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest openFDA (real data)
# MAGIC Reads drug **shortages** and drug **recalls** JSON lines from the raw volume and writes:
# MAGIC - `bronze_fda_shortages`, `bronze_fda_recalls` (as delivered)
# MAGIC - `silver_fda_shortages`, `silver_fda_recalls` (typed, normalized columns)
# MAGIC
# MAGIC If the files are missing, empty tables are created so the rest of the job still runs.

# COMMAND ----------

dbutils.widgets.text("catalog", "ankita_behera")
dbutils.widgets.text("schema", "pharma_scm")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw/openfda"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType


def path_exists(p: str) -> bool:
    try:
        dbutils.fs.ls(p)
        return True
    except Exception:
        return False


def col_or_null(df, *candidates):
    """First existing (possibly nested 'a.b') column among candidates, arrays joined to text."""
    for c in candidates:
        try:
            dtype = df.select(c).schema.fields[0].dataType
        except Exception:
            continue
        col = F.col(c)
        if isinstance(dtype, ArrayType):
            col = F.array_join(col.cast("array<string>"), "; ")
        elif isinstance(dtype, StructType):
            col = F.to_json(col)
        return col.cast("string")
    return F.lit(None).cast("string")


def to_date_any(col):
    return F.coalesce(
        F.expr(f"try_to_date({col}, 'yyyyMMdd')"),
        F.expr(f"try_to_date({col}, 'MM/dd/yyyy')"),
        F.expr(f"try_to_date({col}, 'yyyy-MM-dd')"),
    )

# COMMAND ----------

# MAGIC %md ## Drug shortages

# COMMAND ----------

src = f"{RAW}/shortages.jsonl"
if path_exists(src):
    raw = spark.read.json(src)
    raw.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_fda_shortages")
    s = raw.select(
        col_or_null(raw, "generic_name", "openfda.generic_name").alias("generic_name"),
        col_or_null(raw, "proprietary_name", "openfda.brand_name").alias("brand_name"),
        col_or_null(raw, "company_name", "openfda.manufacturer_name").alias("company_name"),
        col_or_null(raw, "dosage_form").alias("dosage_form"),
        col_or_null(raw, "therapeutic_category").alias("therapeutic_category"),
        col_or_null(raw, "status").alias("status"),
        col_or_null(raw, "shortage_reason", "reason", "related_info").alias("shortage_reason"),
        col_or_null(raw, "initial_posting_date").alias("_posted"),
        col_or_null(raw, "update_date").alias("_updated"),
        col_or_null(raw, "discontinued_date").alias("_discontinued"),
    )
    s = (
        s.withColumn("initial_posting_date", to_date_any("_posted"))
        .withColumn("update_date", to_date_any("_updated"))
        .withColumn("discontinued_date", to_date_any("_discontinued"))
        .drop("_posted", "_updated", "_discontinued")
        .withColumn("generic_name_lc", F.lower(F.col("generic_name")))
    )
else:
    print(f"WARNING: {src} not found - creating empty shortage tables")
    s = spark.createDataFrame(
        [],
        "generic_name string, brand_name string, company_name string, dosage_form string, "
        "therapeutic_category string, status string, shortage_reason string, initial_posting_date date, "
        "update_date date, discontinued_date date, generic_name_lc string",
    )
s.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_fda_shortages")
print("silver_fda_shortages:", spark.table("silver_fda_shortages").count())

# COMMAND ----------

# MAGIC %md ## Drug recalls (enforcement reports)

# COMMAND ----------

src = f"{RAW}/recalls.jsonl"
if path_exists(src):
    raw = spark.read.json(src)
    raw.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_fda_recalls")
    r = raw.select(
        col_or_null(raw, "recall_number").alias("recall_number"),
        col_or_null(raw, "classification").alias("classification"),
        col_or_null(raw, "status").alias("status"),
        col_or_null(raw, "reason_for_recall").alias("reason_for_recall"),
        col_or_null(raw, "recalling_firm").alias("recalling_firm"),
        col_or_null(raw, "country").alias("country"),
        col_or_null(raw, "product_description").alias("product_description"),
        col_or_null(raw, "openfda.generic_name").alias("generic_name"),
        col_or_null(raw, "voluntary_mandated").alias("voluntary_mandated"),
        col_or_null(raw, "recall_initiation_date").alias("_init"),
        col_or_null(raw, "report_date").alias("_report"),
    )
    r = (
        r.withColumn("recall_initiation_date", to_date_any("_init"))
        .withColumn("report_date", to_date_any("_report"))
        .drop("_init", "_report")
        .withColumn("search_text_lc", F.lower(F.concat_ws(" ", "generic_name", "product_description")))
    )
else:
    print(f"WARNING: {src} not found - creating empty recall tables")
    r = spark.createDataFrame(
        [],
        "recall_number string, classification string, status string, reason_for_recall string, "
        "recalling_firm string, country string, product_description string, generic_name string, "
        "voluntary_mandated string, recall_initiation_date date, report_date date, search_text_lc string",
    )
r.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_fda_recalls")
print("silver_fda_recalls:", spark.table("silver_fda_recalls").count())
