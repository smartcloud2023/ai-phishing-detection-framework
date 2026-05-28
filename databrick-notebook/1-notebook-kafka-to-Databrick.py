# This notebook builds a streaming ingestion pipeline in Databricks that:

# reads attack events from Kafka

# consumes data from three different honeypot topics

# parses their JSON payloads

# normalizes them into one common schema

# writes the result into a Delta table

# stores progress in a checkpoint so processing is reliable







# Import pyspark.sql function and other spark sql dependencies
#=============================================================
from pyspark.sql import functions as F
from pyspark.sql.types import *

# I imported PySpark SQL functions and types because the Kafka payloads are semi-structured JSON, 
# so I needed Spark transformations 
# and explicit schemas to parse and normalize them safely.


kafka_bootstrap = "78.141.232.142:9094"
topics = "cowrie-command-input,cowrie-command-suspicious,honeytrap-network-attack-events"

# I centralized the connection and storage parameters at the top of the notebook so the pipeline is 
# easier to maintain and deploy. I used a Unity Catalog Volume for checkpointing because the workspace had DBFS root disabled.

catalog_name = "honeypot"
schema_name = "default"
table_name = "honeypot_unified"
checkpoint_path = "/Volumes/honeypot/default/honeypot_volume/checkpoints/honeypot_unified_v3"


# Timestamp cleaning function
#=============================
# I created a timestamp normalization function because the honeypot sources were emitting inconsistent timestamp 
# strings that Spark could not parse directly. I used try_to_timestamp instead of to_timestamp so malformed values become null
# rather than failing the pipeline, which makes the stream more fault-tolerant.

def parse_messy_timestamp(col_name):
    cleaned = F.regexp_replace(F.col(col_name), r"\sGMT$", "")
    cleaned = F.regexp_replace(cleaned, r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}):(\d+)$", r"$1.$2")
    return F.try_to_timestamp(cleaned)

# 
# I used Structured Streaming with Kafka as the source and selected both the payload and key Kafka metadata. 
# I kept topic, partition, offset, and Kafka timestamp for traceability and debugging. I used startingOffsets = earliest 
# so I could ingest historical records already present in the topics.

raw_df = (
    spark.readStream
         .format("kafka")
         .option("kafka.bootstrap.servers", kafka_bootstrap)
         .option("subscribe", topics)
         .option("startingOffsets", "earliest")
         .load()
         .select(
             F.col("topic"),
             F.col("partition"),
             F.col("offset"),
             F.col("timestamp").alias("kafka_timestamp"),
             F.col("value").cast("string").alias("raw_json")
         )
)

# Defining the schema for the respective Honeypot payloads parameters. 
# =====================================================================
# I defined explicit schemas per topic type because the payload structure differs between Cowrie and Honeytrap. 
# Explicit schemas improve reliability and parsing performance and make the pipeline more predictable than schema inference.

cowrie_schema = StructType([
    StructField("@timestamp", DoubleType(), True),
    StructField("eventid", StringType(), True),
    StructField("input", StringType(), True),
    StructField("message", StringType(), True),
    StructField("sensor", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("src_ip", StringType(), True),
    StructField("session", StringType(), True)
])

honeytrap_schema = StructType([
    StructField("@timestamp", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("protocol", StringType(), True),
    StructField("src_ip", StringType(), True),
    StructField("src_port", StringType(), True),
    StructField("dst_ip", StringType(), True),
    StructField("dst_port", StringType(), True),
    StructField("hash1", StringType(), True),
    StructField("hash2", StringType(), True),
    StructField("bytes", StringType(), True),
    StructField("honeypot", StringType(), True)
])

# Resharping the Cowrie-Command-input
#=====================================


# Parsing Cowrie command input topic
#===================================
# This extracts only rows from the Kafka topic cowrie-command-input, parses the JSON, and reshapes it into the common output schema.

# I filtered each topic and parsed it separately because each topic has a different semantic meaning. 
# For Cowrie command-input events, I mapped the available fields into a common unified schema and explicitly 
# filled non-applicable fields with nulls so that all sources could later be merged consistently.


cowrie_cmd_df = (
    raw_df.filter(F.col("topic") == "cowrie-command-input")
          .withColumn("j", F.from_json("raw_json", cowrie_schema))
          .select(
              parse_messy_timestamp("j.timestamp").alias("event_time"),
              F.col("kafka_timestamp"),
              F.col("topic").alias("source_topic"),
              F.lit("cowrie").alias("honeypot"),
              F.col("j.eventid").alias("event_type"),
              F.col("j.src_ip").alias("src_ip"),
              F.lit(None).cast("string").alias("src_port"),
              F.lit(None).cast("string").alias("dst_ip"),
              F.lit(None).cast("string").alias("dst_port"),
              F.col("j.input").alias("command"),
              F.col("j.message").alias("message"),
              F.col("j.session").alias("session"),
              F.col("j.sensor").alias("sensor"),
              F.lit(None).cast("string").alias("protocol"),
              F.lit(None).cast("string").alias("payload_hash_1"),
              F.lit(None).cast("string").alias("payload_hash_2"),
              F.lit(None).cast("string").alias("bytes"),
              F.col("partition").alias("kafka_partition"),
              F.col("offset").alias("kafka_offset"),
              F.col("raw_json")
          )
)


# Parsing Cowrie suspicious commands
#===================================

# I used coalesce for suspicious command events so the event type remains populated even if the source payload is missing eventid. 
# That makes the downstream dataset more robust and semantically complete.

cowrie_susp_df = (
    raw_df.filter(F.col("topic") == "cowrie-command-suspicious")
          .withColumn("j", F.from_json("raw_json", cowrie_schema))
          .select(
              parse_messy_timestamp("j.timestamp").alias("event_time"),
              F.col("kafka_timestamp"),
              F.col("topic").alias("source_topic"),
              F.lit("cowrie").alias("honeypot"),
              F.coalesce(F.col("j.eventid"), F.lit("cowrie.command.suspicious")).alias("event_type"),
              F.col("j.src_ip").alias("src_ip"),
              F.lit(None).cast("string").alias("src_port"),
              F.lit(None).cast("string").alias("dst_ip"),
              F.lit(None).cast("string").alias("dst_port"),
              F.col("j.input").alias("command"),
              F.col("j.message").alias("message"),
              F.col("j.session").alias("session"),
              F.col("j.sensor").alias("sensor"),
              F.lit(None).cast("string").alias("protocol"),
              F.lit(None).cast("string").alias("payload_hash_1"),
              F.lit(None).cast("string").alias("payload_hash_2"),
              F.lit(None).cast("string").alias("bytes"),
              F.col("partition").alias("kafka_partition"),
              F.col("offset").alias("kafka_offset"),
              F.col("raw_json")
          )
)

# Parsing Honeytrap network events
#========================================================== 
# Honeytrap events are network-focused rather than command-focused, so I mapped network-specific fields into 
# the common schema and filled command-specific fields with nulls. 
# I used a fixed event type of network.attack to preserve semantic meaning across the unified table.
honeytrap_df = (
    raw_df.filter(F.col("topic") == "honeytrap-network-attack-events")
          .withColumn("j", F.from_json("raw_json", honeytrap_schema))
          .select(
              parse_messy_timestamp("j.timestamp").alias("event_time"),
              F.col("kafka_timestamp"),
              F.col("topic").alias("source_topic"),
              F.col("j.honeypot").alias("honeypot"),
              F.lit("network.attack").alias("event_type"),
              F.col("j.src_ip").alias("src_ip"),
              F.col("j.src_port").alias("src_port"),
              F.col("j.dst_ip").alias("dst_ip"),
              F.col("j.dst_port").alias("dst_port"),
              F.lit(None).cast("string").alias("command"),
              F.lit(None).cast("string").alias("message"),
              F.lit(None).cast("string").alias("session"),
              F.lit(None).cast("string").alias("sensor"),
              F.col("j.protocol").alias("protocol"),
              F.col("j.hash1").alias("payload_hash_1"),
              F.col("j.hash2").alias("payload_hash_2"),
              F.col("j.bytes").alias("bytes"),
              F.col("partition").alias("kafka_partition"),
              F.col("offset").alias("kafka_offset"),
              F.col("raw_json")
          )
)

unified_df = (
    cowrie_cmd_df
        .unionByName(cowrie_susp_df)
        .unionByName(honeytrap_df)
        .withColumn("ingest_time", F.current_timestamp())
)

query = (
    unified_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(f"{catalog_name}.{schema_name}.{table_name}")
)

query.awaitTermination()