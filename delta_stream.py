import os
os.environ["PYSPARK_PYTHON"] = r"C:\Users\ayush\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\ayush\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
    "io.delta:delta-spark_2.12:3.2.0 pyspark-shell"
)

import json
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, last, from_json
from pyspark.sql.types import StructType, StringType, DoubleType
from delta import configure_spark_with_delta_pip

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

builder = SparkSession.builder \
    .appName("CryptoDeltaPipeline") \
    .master("local[*]") \
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.driver.memory", "2g")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE   = r"C:\Users\ayush\OneDrive\Desktop\PYSPARK\delta"
BRONZE = BASE + r"\bronze"
SILVER = BASE + r"\silver"
GOLD   = BASE + r"\gold"
CKPT   = r"C:\Users\ayush\OneDrive\Desktop\PYSPARK\checkpoints"

schema = StructType() \
    .add("symbol",    StringType()) \
    .add("price",     DoubleType()) \
    .add("currency",  StringType()) \
    .add("timestamp", DoubleType())

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-prices") \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw.select(
    from_json(col("value").cast("string"), schema).alias("d")
).select("d.*")

def write_bronze(batch_df, batch_id):
    if batch_df.count() == 0: return
    batch_df.write.format("delta").mode("append").save(BRONZE)
    print(f"[BRONZE] batch {batch_id} — {batch_df.count()} rows")

def write_silver(batch_df, batch_id):
    if batch_df.count() == 0: return
    clean = batch_df.filter(col("price") > 0).dropDuplicates(["symbol", "timestamp"])
    clean.write.format("delta").mode("append").save(SILVER)
    print(f"[SILVER] batch {batch_id} — {clean.count()} rows")

def write_gold(batch_df, batch_id):
    if batch_df.count() == 0: return
    gold_df = batch_df.groupBy("symbol").agg(
        avg("price").alias("avg_price"),
        max("price").alias("high"),
        min("price").alias("low"),
        last("price").alias("last_price")
    )
    gold_df.write.format("delta").mode("append").save(GOLD)
    for row in batch_df.collect():
        r.set(f"price:{row['symbol']}", json.dumps({
            "symbol": row["symbol"], "price": row["price"],
            "currency": row["currency"], "timestamp": row["timestamp"]
        }), ex=60)
        print(f"[GOLD] {row['symbol']} = ${row['price']}")

q1 = parsed.writeStream.foreachBatch(write_bronze) \
    .option("checkpointLocation", CKPT + r"\bronze") \
    .trigger(processingTime="3 seconds").start()

q2 = parsed.writeStream.foreachBatch(write_silver) \
    .option("checkpointLocation", CKPT + r"\silver") \
    .trigger(processingTime="3 seconds").start()

q3 = parsed.writeStream.foreachBatch(write_gold) \
    .option("checkpointLocation", CKPT + r"\gold") \
    .trigger(processingTime="3 seconds").start()

print("\n[PIPELINE] Bronze + Silver + Gold streaming...")
print("[PIPELINE] Press Ctrl+C to stop\n")
spark.streams.awaitAnyTermination()