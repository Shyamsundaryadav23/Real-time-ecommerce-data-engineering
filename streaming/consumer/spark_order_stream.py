
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

KAFKA_TOPIC = "ecommerce.orders"
KAFKA_BOOTSTRAP = "localhost:9092"

OUTPUT_PATH = PROJECT_ROOT / "data" / "silver" / "streaming" / "orders"
CHECKPOINT_PATH = (
    PROJECT_ROOT / "streaming" / "data" / "checkpoints" / "orders"
)

KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
)


def main():
    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
    CHECKPOINT_PATH.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("EcommerceKafkaOrderStreaming")
        .master("local[*]")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    event_schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("source", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField(
            "data",
            StructType([
                StructField("order_id", StringType(), True),
                StructField("customer_id", StringType(), True),
                StructField("order_status", StringType(), True),
                StructField("order_purchase_timestamp", StringType(), True),
                StructField("order_approved_at", StringType(), True),
                StructField("order_delivered_carrier_date", StringType(), True),
                StructField("order_delivered_customer_date", StringType(), True),
                StructField("order_estimated_delivery_date", StringType(), True),
            ]),
            True,
        ),
    ])

    try:
        # Read events from Kafka.
        kafka_stream = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 100)
            .load()
        )

        # Parse JSON events.
        parsed = kafka_stream.select(
            F.from_json(
                F.col("value").cast("string"),
                event_schema
            ).alias("event")
        )

        # Extract and clean fields.
        extracted = parsed.select(
            F.col("event.event_id").alias("event_id"),
            F.col("event.event_type").alias("event_type"),
            F.col("event.source").alias("source"),
            F.col("event.event_timestamp").alias("raw_event_timestamp"),
            F.col("event.data.order_id").alias("order_id"),
            F.col("event.data.customer_id").alias("customer_id"),
            F.col("event.data.order_status").alias("order_status"),
            F.col("event.data.order_purchase_timestamp").alias(
                "raw_purchase_timestamp"
            ),
            F.col("event.data.order_approved_at").alias(
                "raw_approved_timestamp"
            ),
            F.col("event.data.order_delivered_carrier_date").alias(
                "raw_carrier_timestamp"
            ),
            F.col("event.data.order_delivered_customer_date").alias(
                "raw_customer_timestamp"
            ),
            F.col("event.data.order_estimated_delivery_date").alias(
                "raw_estimated_delivery_date"
            ),
        )

        # Convert empty strings to NULL and parse dates safely.
        silver = (
            extracted
            .withColumn(
                "event_timestamp",
                F.try_to_timestamp(
                    F.nullif(F.col("raw_event_timestamp"), F.lit(""))
                )
            )
            .withColumn(
                "order_purchase_timestamp",
                F.try_to_timestamp(
                    F.nullif(F.col("raw_purchase_timestamp"), F.lit(""))
                )
            )
            .withColumn(
                "order_approved_at",
                F.try_to_timestamp(
                    F.nullif(F.col("raw_approved_timestamp"), F.lit(""))
                )
            )
            .withColumn(
                "order_delivered_carrier_date",
                F.try_to_timestamp(
                    F.nullif(F.col("raw_carrier_timestamp"), F.lit(""))
                )
            )
            .withColumn(
                "order_delivered_customer_date",
                F.try_to_timestamp(
                    F.nullif(F.col("raw_customer_timestamp"), F.lit(""))
                )
            )
            .withColumn(
                "order_estimated_delivery_date",
                F.expr(
                    "try_cast(nullif(raw_estimated_delivery_date, '') AS DATE)"
                )
            )
            .withColumn(
                "ingestion_timestamp",
                F.current_timestamp()
            )
            .select(
                "event_id",
                "event_type",
                "source",
                "event_timestamp",
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
                "ingestion_timestamp",
            )
            .filter(
                F.col("order_id").isNotNull()
                & F.col("customer_id").isNotNull()
            )
        )

        # Write processed events into the Silver Parquet layer.
        query = (
            silver.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", str(OUTPUT_PATH))
            .option("checkpointLocation", str(CHECKPOINT_PATH))
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

        print("\n========== SPARK STREAMING COMPLETED ==========")
        print("Output:", OUTPUT_PATH)

        result = spark.read.parquet(str(OUTPUT_PATH))

        total_records = result.count()
        distinct_orders = result.select("order_id").distinct().count()
        null_approval_dates = result.filter(
            F.col("order_approved_at").isNull()
        ).count()

        print("Silver streaming records:", total_records)
        print("Distinct orders:", distinct_orders)
        print("Missing approval timestamps:", null_approval_dates)

        print("\nSILVER STREAMING SCHEMA")
        result.printSchema()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
