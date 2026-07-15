"""Learning Spark 3e -- Chapter 3, Example 3-16: Read and write with AVRO.

Avro (used by Kafka for message (de)serialization) maps directly to JSON and is
efficient for write-heavy row workloads. It is built into Spark but ships as a
separate artifact: a stock `pip install pyspark` does not bundle it, so the
session pulls `spark-avro` from Maven Central. If that download is unavailable
(offline / proxy) the example prints guidance and skips.
Guide: https://spark.apache.org/docs/latest/sql-data-sources-avro.html

Run: python example_3_16_avro.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_16")
    spark = _common.get_spark(
        "Example 3-16", packages=[_common.avro_package()], work_dir=work_dir
    )
    orders_df = _common.orders_df(spark)
    fmt = work_dir

    orders_df.write.mode("overwrite").format("avro").save(f"{fmt}/orders-avro/")
    spark.read.format("avro").load(f"{fmt}/orders-avro/").show(3)

    assert spark.read.format("avro").load(f"{fmt}/orders-avro/").count() == orders_df.count()
    print("Example 3-16 OK")


if __name__ == "__main__":
    _common.run_example(main, needs="avro")
