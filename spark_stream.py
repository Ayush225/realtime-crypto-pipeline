import os
os.environ["PYSPARK_PYTHON"] = r"C:\Users\ayush\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\ayush\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

import json
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType

# Redis connection
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

spark = SparkSession.builder \
    .appName("CryptoStream") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType() \
    .add("symbol", StringType()) \
    .add("price", DoubleType()) \
    .add("currency", StringType()) \
    .add("timestamp", DoubleType())

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-prices") \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Write each batch to Redis
def write_to_redis(batch_df, batch_id):
    rows = batch_df.collect()
    for row in rows:
        key = f"price:{row['symbol']}"
        value = json.dumps({
            "symbol": row["symbol"],
            "price":  row["price"],
            "currency": row["currency"],
            "timestamp": row["timestamp"]
        })
        r.set(key, value, ex=60)  # expires after 60 seconds
        print(f"Redis ← {row['symbol']} = ${row['price']}")

query = parsed.writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_redis) \
    .trigger(processingTime="3 seconds") \
    .start()

print("Streaming to Redis... press Ctrl+C to stop\n")
query.awaitTermination()