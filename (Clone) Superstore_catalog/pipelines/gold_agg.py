from pyspark.sql.functions import col, sum as _sum
import pyspark.sql.functions as F

# -------------------------------
# 3. Gold Layer: Aggregated Business View
# -------------------------------

df_silver = spark.table("silver_superstore_clean")

df_gold = (df_silver.groupBy("Region", "Category")
    .agg(_sum("Sales").alias("Total_Sales"),
         _sum("Profit").alias("Total_Profit")))

df_gold = df_gold.select(*list(dict.fromkeys(df_gold.columns)))

# Write Gold
df_gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_superstore_summary")

# -------------------------------
# Validate
# -------------------------------
gold_table = spark.table("gold_superstore_summary")
gold_table.show(5)
print("Gold count:", df_gold.count())
