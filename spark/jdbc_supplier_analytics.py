import os
from getpass import getuser
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    round as spark_round,
    sum as spark_sum,
    when,
)


ROOT = Path(__file__).resolve().parents[1]

JDBC_JAR = ROOT / "jars" / "postgresql-42.7.7.jar"

DB_NAME = os.getenv("DB_NAME", "project04_logistics")

if DB_NAME != "project04_logistics":
    raise ValueError("Refusing to access another project database.")

if not JDBC_JAR.is_file():
    raise FileNotFoundError(
        f"PostgreSQL JDBC driver not found: {JDBC_JAR}"
    )


def main():
    spark = (
        SparkSession.builder
        .appName("Project04-PostgreSQL-JDBC")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", str(JDBC_JAR))
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        jdbc_url = (
            f"jdbc:postgresql://"
            f"{os.getenv('DB_HOST', '127.0.0.1')}:"
            f"{os.getenv('DB_PORT', '5432')}/"
            f"{DB_NAME}"
        )

        reader = (
            spark.read
            .format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", "logistics.shipment_status")
            .option("driver", "org.postgresql.Driver")
            .option("user", os.getenv("DB_USER", getuser()))
        )

        if os.getenv("DB_PASSWORD"):
            reader = reader.option(
                "password",
                os.environ["DB_PASSWORD"],
            )

        shipments = reader.load()

        print("\nPOSTGRESQL JDBC CONNECTION SUCCESSFUL")

        shipment_count = shipments.count()

        print(f"Shipments loaded via JDBC: {shipment_count}")
        print(f"Spark partitions: {shipments.rdd.getNumPartitions()}")

        supplier_metrics = (
            shipments.groupBy("supplier_id")
            .agg(
                count("*").alias("total_shipments"),

                spark_sum(
                    when(
                        col("latest_event_type")
                        == "SHIPMENT_DELAYED",
                        1,
                    ).otherwise(0)
                ).alias("active_delayed_shipments"),

                spark_sum(
                    when(
                        col("latest_event_type")
                        == "SHIPMENT_DELIVERED",
                        1,
                    ).otherwise(0)
                ).alias("delivered_shipments"),

                spark_sum(
                    when(
                        col("latest_event_type")
                        == "SHIPMENT_DELAYED",
                        col("quantity") * col("delay_days"),
                    ).otherwise(0)
                ).alias("delay_weighted_units"),

                spark_round(
                    avg("delay_days"), 2
                ).alias("avg_recorded_delay_days"),
            )
            .orderBy(
                col("delay_weighted_units").desc()
            )
        )

        print("\nSUPPLIER METRICS VIA SPARK JDBC")

        supplier_metrics.show(truncate=False)

        supplier_count = supplier_metrics.count()

        assert shipment_count == 284, (
            f"Unexpected shipment count: {shipment_count}"
        )

        assert supplier_count == 5, (
            f"Unexpected supplier count: {supplier_count}"
        )

        print("\nSUCCESS: Direct Spark JDBC ingestion passed")
        print(f"Shipments processed: {shipment_count}")
        print(f"Suppliers analyzed: {supplier_count}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
