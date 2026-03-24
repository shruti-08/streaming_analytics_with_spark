









# import the necessary libraries.
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum, window, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Create a Spark session
spark = SparkSession.builder.appName("WindowedFareAggregation").getOrCreate()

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
parsed_stream = parsed_stream.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
watermarked = parsed_stream.withWatermark("timestamp", "10 minutes")

# Perform windowed aggregation: sum of fare_amount over a 5-minute window sliding by 1 minute
windowed_agg = watermarked.groupBy(
    window(col("timestamp"), "5 minutes", "1 minute")
).agg(sum("fare_amount").alias("total_fare"))

# Extract window start and end times as separate columns
result = windowed_agg.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("total_fare")
)

# Define a function to write each batch to a CSV file with column names
def write_to_csv(batch_df, batch_id):
    batch_df.write.mode("overwrite").option("header", True).csv(f"output/task3/batch_{batch_id}")

# Use foreachBatch to apply the function to each micro-batch
query = result.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_csv) \
    .option("checkpointLocation", "output/task3_checkpoint/") \
    .start()

query.awaitTermination()