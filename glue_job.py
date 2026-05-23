import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType


args=getResolvedOptions(sys.argv,["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)



BUCKET = "e-commerce-pipeline-shiva"  
RAW_PATH      = f"s3://{BUCKET}/raw/"
PROCESSED_PATH = f"s3://{BUCKET}/processed/orders/"


df_raw=(
    spark.read
        .option("header","true")
        .option("inferSchema","true")
        .csv(RAW_PATH)
)

print(f"loaded {df_raw.count()} rows, {len(df_raw.columns)} columns")
df_raw.printSchema()


#clean nulls
df_clean=df_raw\
    .withColumn(
        "customer_email",
        F.coalesce(F.col("customer_email"), F.lit("unknown@noemail.com"))

    )\
    .withColumn(
        "city",
        F.coalesce(F.col("city"), F.lit("Unknown"))
    )

before_count = df_clean.count()
df_clean = df_clean.dropna(subset=["order_id", "product_id", "total_amount"])
after_count = df_clean.count()
print(f"dropped {before_count - after_count} rows with critical nulls")
print(f"remaining: {after_count} rows")


#fixing data types
df_typed=df_clean\
    .withColumn("quantity",F.col("quantity").cast(IntegerType())) \
    .withColumn("unit_price",   F.col("unit_price").cast(DoubleType())) \
    .withColumn("total_amount", F.col("total_amount").cast(DoubleType())) \
    .withColumn("order_date",   F.to_date(F.col("order_date"), "yyyy-MM-dd"))

print("types fixed")

#derive usedul columns
df_enriched=df_typed\
    .withColumn("order_year",F.year("order_date"))\
    .withColumn("order_month", F.month("order_date"))\
    .withColumn("order_day",   F.dayofmonth("order_date")) \
    .withColumn("day_of_week", F.date_format("order_date", "EEEE")) \
    \
    .withColumn(
        "is_weekend",
        F.when(F.dayofweek("order_date").isin(1, 7), True).otherwise(False)
    ) \
    \
    .withColumn(
        "price_bucket",
        F.when(F.col("total_amount") < 1000,  "Low")
         .when(F.col("total_amount") < 10000, "Medium")
         .otherwise("High")
    ) \
    \
    .withColumn("ingestion_timestamp", F.current_timestamp())

print("derived columns added")


#rank by customer
#on each order highest to lowest spend
window_spec=Window.partitionBy("customer_id").orderBy(F.desc("total_amount"))

df_final=df_enriched.withColumn(
    "order_rank_by_spend",
    F.row_number().over(window_spec)
)



#bussines data
df_final.groupBy("category")\
    .agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("total_amount"),2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value")
    )\
    .orderBy(F.desc("total_revenue")) \
    .show()


#sample final enriched rows
df_final.select(
    "order_id", "customer_id", "product_name", "total_amount",
    "price_bucket", "day_of_week", "is_weekend", "order_rank_by_spend"
).show(5)


df_final.write \
    .mode("overwrite") \
    .partitionBy("order_year", "order_month") \
    .parquet(PROCESSED_PATH)

print("processed data written to s3")

job.commit()