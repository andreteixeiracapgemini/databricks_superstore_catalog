
from pyspark.sql.functions import col, sum as _sum
import pyspark.sql.functions as F

# -------------------------------
# Drop existing tables to avoid schema conflicts
# -------------------------------
spark.sql("DROP TABLE IF EXISTS bronze_superstore_raw")
spark.sql("DROP TABLE IF EXISTS silver_superstore_clean")
spark.sql("DROP TABLE IF EXISTS gold_superstore_summary")

# -------------------------------
# 1. Bronze Layer: Raw Ingestion
# -------------------------------
bronze_path = "dbfs:/Workspace/Users/andre-marques.teixeira@capgemini.com/Sample - Superstore.csv"

df_bronze = (spark.read
    .option("header", "true")
    .option("inferSchema", "false")  # Read all as STRING
    .option("mode", "DROPMALFORMED") # Drop malformed rows
    .csv(bronze_path))

# Rename columns: replace spaces with underscores
for c in df_bronze.columns:
    df_bronze = df_bronze.withColumnRenamed(c, c.replace(" ", "_"))

# Keep only expected columns
expected_cols = ["Row_ID","Order_ID","Order_Date","Ship_Date","Ship_Mode","Customer_ID",
                 "Customer_Name","Segment","Country","City","State","Postal_Code","Region",
                 "Product_ID","Category","Sub-Category","Product_Name","Sales","Quantity",
                 "Discount","Profit"]

df_bronze = df_bronze.select([c for c in expected_cols if c in df_bronze.columns])

# Write Bronze
df_bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_superstore_raw")

# -------------------------------
# Validate
# -------------------------------
spark.table("bronze_superstore_raw").show(5)
print("Bronze count:", df_bronze.count())

