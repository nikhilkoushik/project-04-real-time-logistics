from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count


def main():
    spark = (
        SparkSession.builder
        .appName("Project04-Spark-Smoke-Test")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        data = [
            ("SUP-001", 5),
            ("SUP-001", 2),
            ("SUP-002", 7),
            ("SUP-002", 3),
            ("SUP-003", 0),
        ]

        df = spark.createDataFrame(
            data,
            ["supplier_id", "delay_days"],
        )

        result = (
            df.groupBy("supplier_id")
            .agg(
                count("*").alias("shipments"),
                avg("delay_days").alias("avg_delay_days"),
            )
            .orderBy("supplier_id")
        )

        print("\nSPARK SUPPLIER ANALYTICS")
        result.show(truncate=False)

        assert result.count() == 3
        print("SUCCESS: Spark transformation passed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
