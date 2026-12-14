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

df_aisles = spark.read.format("csv").option("header", "true").load("Files/bronze/aisles.csv")
display(df_aisles)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_aisles.write.format("delta").mode("overwrite").saveAsTable("bronze_aisles")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Mapping : table cible -> fichier source
fichiers = {
    "bronze_aisles":                "aisles.csv",
    "bronze_departments":           "departments.csv",
    "bronze_products":              "products.csv",
    "bronze_orders":                "orders.csv",
    "bronze_order_products_prior":  "order_products__prior.csv",
}

for table, fichier in fichiers.items():
    df = spark.read.format("csv").option("header", "true").load(f"Files/bronze/{fichier}")
    df.write.format("delta").mode("overwrite").saveAsTable(table)
    print(f"{table} : {df.count()} lignes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
