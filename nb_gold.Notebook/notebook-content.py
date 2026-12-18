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

products    = spark.read.table("silver_products")
aisles      = spark.read.table("silver_aisles")
departments = spark.read.table("silver_departments")

dim_products = (
    products
    .join(aisles,      on="aisle_id",      how="left")
    .join(departments, on="department_id", how="left")
    .select("product_id", "product_name", "aisle", "department")
)
dim_products.write.format("delta").mode("overwrite").saveAsTable("gold_dim_products")
print(f"gold_dim_products : {dim_products.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_orders = spark.read.table("silver_orders").select(
    "order_id", "user_id", "order_number",
    "order_dow", "order_hour_of_day", "days_since_prior_order"
)
dim_orders.write.format("delta").mode("overwrite").saveAsTable("gold_dim_orders")
print(f"gold_dim_orders : {dim_orders.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fct = spark.read.table("silver_order_products").select(
    "order_id", "product_id", "add_to_cart_order", "reordered"
)
fct.write.format("delta").mode("overwrite").saveAsTable("gold_fct_order_products")
print(f"gold_fct_order_products : {fct.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fct          = spark.read.table("gold_fct_order_products")
dim_orders   = spark.read.table("gold_dim_orders")
dim_products = spark.read.table("gold_dim_products")

# Lignes de faits dont la commande n'existe pas dans la dimension
orphelins_orders   = fct.join(dim_orders,   on="order_id",   how="left_anti").count()
# Lignes de faits dont le produit n'existe pas dans la dimension
orphelins_products = fct.join(dim_products, on="product_id", how="left_anti").count()

print(f"Faits sans commande correspondante : {orphelins_orders}")
print(f"Faits sans produit correspondant  : {orphelins_products}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
