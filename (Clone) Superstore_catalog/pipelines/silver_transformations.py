from pyspark.sql.functions import col, sum as _sum
import pyspark.sql.functions as F

# -------------------------------
# 2. Silver Layer: Clean & Standardize
# -------------------------------

# Read Bronze table
df_bronze = spark.table("bronze_superstore_raw")

df_silver = (df_bronze
    .withColumn("Order_Date", F.expr("try_to_date(Order_Date, 'MM/dd/yyyy')"))
    .withColumn("Ship_Date", F.expr("try_to_date(Ship_Date, 'MM/dd/yyyy')"))
    .dropDuplicates())

# Filter numeric rows
df_silver = df_silver.filter(F.col("Sales").rlike("^[0-9.]+$") & F.col("Profit").rlike("^[0-9.-]+$"))

# Cast numeric columns
df_silver = (df_silver
    .withColumn("Sales", col("Sales").cast("double"))
    .withColumn("Profit", col("Profit").cast("double")))

# Remove duplicate columns
df_silver = df_silver.select(*list(dict.fromkeys(df_silver.columns)))

# Log invalid rows count
invalid_rows = df_bronze.filter(~(F.col("Sales").rlike("^[0-9.]+$") & F.col("Profit").rlike("^[0-9.-]+$"))).count()
print(f"Invalid rows dropped: {invalid_rows}")

# Write Silver
df_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_superstore_clean")

#Validate
spark.table("silver_superstore_clean").show(5)
print("Silver count:", df_silver.count())
