# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1ecc390f-9ca1-4078-aa9b-4ba294378d4b",
# META       "default_lakehouse_name": "lh_instacart",
# META       "default_lakehouse_workspace_id": "6d0bf7b1-b73e-45e3-a096-02a02f28982f",
# META       "known_lakehouses": [
# META         {
# META           "id": "1ecc390f-9ca1-4078-aa9b-4ba294378d4b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import col

# --- silver_aisles ---
df_aisles = spark.read.table("bronze_aisles").withColumn("aisle_id", col("aisle_id").cast("int"))
df_aisles.write.format("delta").mode("overwrite").saveAsTable("silver_aisles")

# --- silver_departments ---
df_dep = spark.read.table("bronze_departments").withColumn("department_id", col("department_id").cast("int"))
df_dep.write.format("delta").mode("overwrite").saveAsTable("silver_departments")

print("silver_aisles et silver_departments créées")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- silver_products ---
df_products = (
    spark.read.table("bronze_products")
    .withColumn("product_id",    col("product_id").cast("int"))
    .withColumn("aisle_id",      col("aisle_id").cast("int"))
    .withColumn("department_id", col("department_id").cast("int"))
)
df_products.write.format("delta").mode("overwrite").saveAsTable("silver_products")
print("silver_products créée")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- silver_orders ---
df_orders = (
    spark.read.table("bronze_orders")
    .filter(col("eval_set") == "prior")
    .withColumn("order_id",               col("order_id").cast("int"))
    .withColumn("user_id",                col("user_id").cast("int"))
    .withColumn("order_number",           col("order_number").cast("int"))
    .withColumn("order_dow",              col("order_dow").cast("int"))
    .withColumn("order_hour_of_day",      col("order_hour_of_day").cast("int"))
    .withColumn("days_since_prior_order", col("days_since_prior_order").cast("double"))
    .drop("eval_set")
)
df_orders.write.format("delta").mode("overwrite").saveAsTable("silver_orders")
print(f"silver_orders : {df_orders.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- silver_order_products ---
df_op = (
    spark.read.table("bronze_order_products_prior")
    .withColumn("order_id",          col("order_id").cast("int"))
    .withColumn("product_id",        col("product_id").cast("int"))
    .withColumn("add_to_cart_order", col("add_to_cart_order").cast("int"))
    .withColumn("reordered",         col("reordered").cast("int"))
)
df_op.write.format("delta").mode("overwrite").saveAsTable("silver_order_products")
print(f"silver_order_products : {df_op.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
