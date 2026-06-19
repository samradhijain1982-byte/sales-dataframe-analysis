from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os

spark = SparkSession.builder \
    .appName("SalesDataFrameAnalysis") \
    .getOrCreate()

os.makedirs("output", exist_ok=True)

# Read CSV into DataFrame
df = spark.read.csv(
    "sales.csv",
    header=True,
    inferSchema=True
)

# ==================================
# 1. Sort Products by Sales
# ==================================

sorted_df = df.orderBy(col("sales").desc())

print("\n===== Products Sorted By Sales =====")
sorted_df.show()

sorted_df.coalesce(1).write.mode("overwrite") \
    .option("header", True) \
    .csv("output/sorted_products.csv")

# ==================================
# 2. Top 3 Highest Sales Products
# ==================================

top3_df = sorted_df.limit(3)

print("\n===== Top 3 Products =====")
top3_df.show()

top3_df.coalesce(1).write.mode("overwrite") \
    .option("header", True) \
    .csv("output/top3_products.csv")

# ==================================
# 3. Sales > 80000
# ==================================

filtered_df = df.filter(col("sales") > 80000)

print("\n===== Products With Sales > 80000 =====")
filtered_df.show()

filtered_df.coalesce(1).write.mode("overwrite") \
    .option("header", True) \
    .csv("output/sales_gt_80000.csv")

spark.stop()