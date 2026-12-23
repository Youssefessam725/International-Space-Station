from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    avg,
    count
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType
)

# Define the structure of incoming ISS JSON data
iss_schema = StructType([
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("altitude", DoubleType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("visibility", StringType(), True),
    StructField("timestamp", LongType(), True)
])

# Create the Spark application
spark = SparkSession.builder \
    .appName("ISS-Live-Tracker") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read live ISS messages from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "iss-positions") \
    .option("startingOffsets", "latest") \
    .load()

# Convert Kafka message value from binary to text
json_df = kafka_df.select(
    col("value").cast("string").alias("json")
)

# Parse JSON into separate columns
iss_df = json_df.select(
    from_json(col("json"), iss_schema).alias("data")
).select("data.*")

# Convert Unix timestamp into Spark timestamp
iss_df = iss_df.withColumn(
    "event_time",
    col("timestamp").cast("timestamp")
)

# Allow up to 2 minutes for late-arriving records
iss_df = iss_df.withWatermark("event_time", "2 minutes")

# Calculate average velocity and altitude per 1-minute window
movement_stats = iss_df.groupBy(
    window(col("event_time"), "1 minute")
).agg(
    avg("velocity").alias("average_velocity"),
    avg("altitude").alias("average_altitude")
)

# Count ISS readings for each visibility class per minute
visibility_stats = iss_df.groupBy(
    window(col("event_time"), "1 minute"),
    col("visibility")
).agg(
    count("*").alias("reading_count")
)

# Display average velocity and altitude
movement_query = movement_stats.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/home/mariam/iss-project/spark/checkpoints/movement") \
    .start()

# Display visibility counts
visibility_query = visibility_stats.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/home/mariam/iss-project/spark/checkpoints/visibility") \
    .start()

# Keep both streaming queries running
spark.streams.awaitAnyTermination()
