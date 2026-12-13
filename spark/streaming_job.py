import os
from urllib.parse import urlparse

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, from_json, round as spark_round, sum as spark_sum, window
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType, StructField, StructType, TimestampType


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders_events")
POSTGRES_URL = os.getenv("POSTGRES_URL", "postgresql://user:password@localhost:5432/orders_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "spark_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "spark_password")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/app/spark_checkpoint/orders")


def parse_pg_connection(jdbc_url: str) -> dict:
    clean_url = jdbc_url.replace("jdbc:", "", 1)
    parsed = urlparse(clean_url)
    return {
        "host": parsed.hostname or "postgres",
        "port": parsed.port or 5432,
        "dbname": parsed.path.lstrip("/") or "orders_db",
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
    }


PG_CONN_PARAMS = parse_pg_connection(POSTGRES_URL)

def upsert_orders_per_minute(batch_df: DataFrame, batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return

    values = [
        (r.window_start, r.window_end, int(r.total_orders), float(r.total_revenue))
        for r in rows
    ]

    sql = """
        INSERT INTO orders_per_minute (window_start, window_end, total_orders, total_revenue, updated_at)
        VALUES %s
        ON CONFLICT (window_start, window_end)
        DO UPDATE SET
            total_orders = EXCLUDED.total_orders,
            total_revenue = EXCLUDED.total_revenue,
            updated_at = CURRENT_TIMESTAMP;
    """

    with psycopg2.connect(**PG_CONN_PARAMS) as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, template="(%s, %s, %s, %s, CURRENT_TIMESTAMP)")
    print(f"[orders_per_minute] Batch {batch_id}: {len(values)} fenêtre(s) mise(s) à jour.")


def upsert_revenue_by_category(batch_df: DataFrame, batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return

    values = [
        (r.window_start, r.window_end, r.category, int(r.order_count), float(r.total_revenue))
        for r in rows
    ]

    sql = """
        INSERT INTO revenue_by_category (window_start, window_end, category, order_count, total_revenue, updated_at)
        VALUES %s
        ON CONFLICT (window_start, window_end, category)
        DO UPDATE SET
            order_count = EXCLUDED.order_count,
            total_revenue = EXCLUDED.total_revenue,
            updated_at = CURRENT_TIMESTAMP;
    """

    with psycopg2.connect(**PG_CONN_PARAMS) as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, template="(%s, %s, %s, %s, %s, CURRENT_TIMESTAMP)")
    print(f"[revenue_by_category] Batch {batch_id}: {len(values)} ligne(s) mise(s) à jour.")



def main() -> None:
    spark = SparkSession.builder.appName("RealTimeOrdersStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    order_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("category", StringType(), False),
        StructField("product", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", DoubleType(), False),
        StructField("total_amount", DoubleType(), False),
        StructField("payment_method", StringType(), False),
        StructField("city", StringType(), True),
        StructField("event_time", TimestampType(), False),
        StructField("is_late_simulated", BooleanType(), True),
    ])

   
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

   
    parsed_orders = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_payload")
        .select(from_json(col("json_payload"), order_schema).alias("data"))
        .select("data.*")
        .filter(col("event_time").isNotNull())
    )

    
    watermarked_orders = parsed_orders.withWatermark("event_time", "2 minutes")

    
    orders_per_min_df = (
        watermarked_orders.groupBy(window(col("event_time"), "1 minute").alias("w"))
        .agg(
            count("order_id").alias("total_orders"),
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        )
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("total_orders"),
            col("total_revenue"),
        )
    )

    
    revenue_by_cat_df = (
        watermarked_orders.groupBy(
            window(col("event_time"), "1 minute").alias("w"),
            col("category"),
        )
        .agg(
            count("order_id").alias("order_count"),
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
        )
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            col("category"),
            col("order_count"),
            col("total_revenue"),
        )
    )

   
    orders_per_min_df.writeStream.outputMode("update") \
        .foreachBatch(upsert_orders_per_minute) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/orders_per_minute") \
        .trigger(processingTime="10 seconds") \
        .start()

    revenue_by_cat_df.writeStream.outputMode("update") \
        .foreachBatch(upsert_revenue_by_category) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/revenue_by_category") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("Spark Structured Streaming démarré !")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()