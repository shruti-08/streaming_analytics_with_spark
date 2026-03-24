from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType












# Create a Spark session
spark = SparkSession.builder.appName("DriverAggregations").getOrCreate()

# Define the schema for incoming JSON data
schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read streaming data from socket
raw_stream = spark.readStream.format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# Parse JSON data into columns using the defined schema
parsed_stream = raw_stream.select(from_json(col("value"), schema).alias("data")).select("data.*")

# Convert timestamp column to TimestampType and add a watermark
from pyspark.sql.functions import to_timestamp
parsed_stream = parsed_stream.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
watermarked = parsed_stream.withWatermark("timestamp", "10 minutes")

# Compute aggregations: total fare and average distance grouped by driver_id
agg_df = watermarked.groupBy("driver_id").agg(
    sum("fare_amount").alias("total_fare"),
    avg("distance_km").alias("avg_distance_km")
)

# Define a function to write each batch to a CSV file
def write_to_csv(batch_df, batch_id):
    batch_df.write.mode("overwrite").option("header", True).csv(f"output/task2/batch_{batch_id}")

# Use foreachBatch to apply the function to each micro-batch
query = agg_df.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_csv) \
    .option("checkpointLocation", "output/task2_checkpoint/") \
    .start()

query.awaitTermination()