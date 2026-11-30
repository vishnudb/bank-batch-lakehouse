# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06_dim_scd2: SCD Type 2 dimensions for customers and accounts
# MAGIC Loads a full daily snapshot and keeps history: a changed row closes the old version and adds a new one.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "batch_catalog")
dbutils.widgets.text("snapshot_date", "2026-11-26")          # e.g. 2026-11-25 (run the dates in order)
dbutils.widgets.text("landing_path", "/Volumes/batch_catalog/bronze/bank/landing")

cat = dbutils.widgets.get("catalog")
snap = dbutils.widgets.get("snapshot_date")
landing = dbutils.widgets.get("landing_path")

if not snap:
    raise ValueError("snapshot_date parameter is required")

END_DATE = F.to_date(F.lit("9999-12-31"))

# COMMAND ----------

display(_sqldf)

# COMMAND ----------

landing

# COMMAND ----------

def scd2_load(entity, key, tracked):
    """entity: 'customers' or 'accounts'; key: business key column; tracked: columns whose change creates a new version."""
    path = f"{landing}/scd/{entity}/snapshot_date={snap}/{entity}.csv"
    target = f"{cat}.bank_silver.dim_{entity}"
    print("path:", path)
    print("target:", target)
    print("key:", key, "| tracked:", tracked)
    int_cols = {"customer_id", "account_id"}
    cols = [key] + [c for c in tracked if c != key]
    src = (spark.read.option("header", True).csv(path)
           .select(*[F.col(c).cast("int").alias(c) if c in int_cols else F.trim(F.col(c)).alias(c) for c in cols])
           .dropDuplicates([key]))

    src = (src.withColumn("row_hash",
                          F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in tracked]), 256))
              .withColumn("snapshot_date", F.to_date(F.lit(snap))))

    # first load: every row is the first version
    if not spark.catalog.tableExists(target):
        (src.withColumn("effective_from", F.col("snapshot_date"))
            .withColumn("effective_to", END_DATE)
            .withColumn("is_current", F.lit(True))
            .drop("snapshot_date")
            .write.format("delta").saveAsTable(target))
        print(entity, "first load:", spark.table(target).count())
        return

    current = spark.table(target).filter("is_current = true")

    # rows whose tracked attributes changed: they need a NEW version inserted
    changed = (src.alias("s").join(current.alias("t"), key)
                  .filter("s.row_hash <> t.row_hash")
                  .select("s.*"))

    # staged = every source row (to match and close old versions) + a second copy of changed rows with a NULL merge key
    # (a NULL key never matches, so that copy is always inserted as the new version)
    staged = (src.withColumn("merge_key", F.col(key))
                 .unionByName(changed.withColumn("merge_key", F.lit(None).cast("int"))))

    insert_values = {c: f"s.{c}" for c in cols}
    insert_values.update({"row_hash": "s.row_hash",
                          "effective_from": "s.snapshot_date",
                          "effective_to": "to_date('9999-12-31')",
                          "is_current": "true"})

    (DeltaTable.forName(spark, target).alias("t")
        .merge(staged.alias("s"), f"t.{key} = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(condition="t.row_hash <> s.row_hash",
                           set={"is_current": "false", "effective_to": "s.snapshot_date"})
        .whenNotMatchedInsert(values=insert_values)
        .execute())

    print(entity, "total rows:", spark.table(target).count(),
          "| current:", spark.table(target).filter("is_current").count())

# COMMAND ----------

scd2_load("customers", "customer_id", ["name", "city", "segment"])
scd2_load("accounts", "account_id", ["customer_id", "branch", "account_type"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks (run after each snapshot date)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- exactly one current row per key, no gaps or overlaps expected
# MAGIC SELECT 'customers' AS dim, COUNT(*) AS total_rows, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows,
# MAGIC        COUNT(DISTINCT customer_id) AS distinct_keys
# MAGIC FROM batch_catalog.bank_silver.dim_customers
# MAGIC UNION ALL
# MAGIC SELECT 'accounts', COUNT(*), SUM(CASE WHEN is_current THEN 1 ELSE 0 END), COUNT(DISTINCT account_id)
# MAGIC FROM batch_catalog.bank_silver.dim_accounts;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN batch_catalog;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, COUNT(*) AS versions
# MAGIC FROM batch_catalog.bank_silver.dim_customers
# MAGIC GROUP BY customer_id HAVING COUNT(*) > 1
# MAGIC ORDER BY versions DESC, customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS customers_changed,
# MAGIC        SUM(CASE WHEN versions = 3 THEN 1 ELSE 0 END) AS three_versions,
# MAGIC        SUM(versions) - COUNT(*) AS extra_rows
# MAGIC FROM (
# MAGIC   SELECT customer_id, COUNT(*) AS versions
# MAGIC   FROM batch_catalog.bank_silver.dim_customers
# MAGIC   GROUP BY customer_id HAVING COUNT(*) > 1
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id FROM batch_catalog.bank_silver.dim_customers
# MAGIC GROUP BY customer_id HAVING COUNT(*) = 3 LIMIT 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, name, city, segment, effective_from, effective_to, is_current
# MAGIC FROM batch_catalog.bank_silver.dim_customers
# MAGIC WHERE customer_id = 48
# MAGIC ORDER BY effective_from;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM batch_catalog.bank_silver.dim_customers
# MAGIC WHERE DATE'2026-11-24' >= effective_from AND DATE'2026-11-24' < effective_to;   -- expect 200
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM batch_catalog.bank_silver.dim_customers
# MAGIC WHERE DATE'2026-11-25' >= effective_from AND DATE'2026-11-25' < effective_to;   -- expect 205

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city FROM batch_catalog.bank_silver.dim_customers
# MAGIC WHERE customer_id = 48 AND DATE'2026-11-25' >= effective_from AND DATE'2026-11-25' < effective_to;   -- Pune