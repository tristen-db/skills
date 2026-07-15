"""Learning Spark 3e -- Chapter 3, Example 3-13: Read and write with Parquet.

Parquet is the default data source in Spark: columnar, compressed, and
self-describing, so no schema is needed on read.
Options: https://spark.apache.org/docs/latest/sql-data-sources-parquet.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_13_parquet.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_13")
    spark = _common.get_spark("Example 3-13", work_dir=work_dir)
    orders_df = _common.orders_df(spark)
    fmt = work_dir

    orders_df.write.mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(f"{fmt}/orders-parquet/")

    # No schema needed on read: Parquet files carry their own.
    spark.read.parquet(f"{fmt}/orders-parquet/").show(3)

    assert spark.read.parquet(f"{fmt}/orders-parquet/").count() == orders_df.count()
    print("Example 3-13 OK")


if __name__ == "__main__":
    main()
