from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, col

# Create Spark Session
spark = (
    SparkSession.builder
    .appName("Customer ETL Pipeline")
    .getOrCreate()
)

print("========== Pipeline Started ==========")

# Read CSV
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/customers.csv")
)

print("=="
"======== Source Data ==========")
df.show()

print(f"Source Record Count : {df.count()}")

# Data Quality Check
df = df.filter(
    col("name").isNotNull() &
    col("salary").isNotNull()
)

# Remove duplicate customer_ids
df = df.dropDuplicates(["customer_id"])

# Add Audit Column
df = df.withColumn("load_date", current_date())

print("========== Clean Data ==========")
df.show()

print(f"Target Record Count : {df.count()}")

# Write Parquet
(
    df.write
    .mode("overwrite")
    .parquet("../output/customers_parquet")
)

print("Parquet file created successfully.")

spark.stop()

print("========== Pipeline Completed ==========")