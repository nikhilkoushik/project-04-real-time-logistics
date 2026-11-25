from collections import Counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    lit,
    round as spark_round,
    sum as spark_sum,
    when,
)
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from pathlib import Path
import sys

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "src")
)

from event_store import get_connection


SCHEMA = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("supplier_id", StringType(), False),
    StructField("latest_event_type", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("delay_days", IntegerType(), False),
])


def load_shipments():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    shipment_id,
                    supplier_id,
                    latest_event_type,
                    quantity,
                    delay_days
                FROM logistics.shipment_status
                ORDER BY shipment_id
            """)
            return cur.fetchall()


def main():
    rows = load_shipments()

    print(f"PostgreSQL shipments loaded: {len(rows)}")

    spark = (
        SparkSession.builder
        .appName("Project04-Supplier-Analytics")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.createDataFrame(rows, schema=SCHEMA)

        df = df.withColumn(
            "is_active_delay",
            when(
                col("latest_event_type") == "SHIPMENT_DELAYED",
                1,
            ).otherwise(0),
        )

        df = df.withColumn(
            "is_delivered",
            when(
                col("latest_event_type") == "SHIPMENT_DELIVERED",
                1,
            ).otherwise(0),
        )

        df = df.withColumn(
            "delay_weighted_units",
            when(
                col("latest_event_type") == "SHIPMENT_DELAYED",
                col("quantity") * col("delay_days"),
            ).otherwise(0),
        )

        supplier_metrics = (
            df.groupBy("supplier_id")
            .agg(
                count("*").alias("total_shipments"),
                spark_sum("is_active_delay").alias(
                    "active_delayed_shipments"
                ),
                spark_sum("is_delivered").alias(
                    "delivered_shipments"
                ),
                spark_sum("delay_weighted_units").alias(
                    "delay_weighted_units"
                ),
                spark_round(
                    avg("delay_days"), 2
                ).alias("avg_recorded_delay_days"),
            )
            .orderBy(
                col("delay_weighted_units").desc()
            )
        )

        print("\nPYSPARK SUPPLIER OPERATIONAL ANALYTICS")
        supplier_metrics.show(truncate=False)

        shipment_count = df.count()
        supplier_count = supplier_metrics.count()

        assert shipment_count == len(rows)
        assert supplier_count == len(
            {row[1] for row in rows}
        )

        print("\nSPARK DATA QUALITY CHECKS PASSED")
        print(f"Shipments processed: {shipment_count}")
        print(f"Suppliers analyzed: {supplier_count}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
