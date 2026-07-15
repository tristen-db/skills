"""Learning Spark 3e -- Chapter 3, Example 3-15: Read and write with CSV.

Text formats carry no type information, so on read you supply an explicit schema.
(FAILFAST mode, added here, makes malformed rows fail loudly instead of silently
becoming nulls.)
Options: https://spark.apache.org/docs/latest/sql-data-sources-csv.html

Runs out of the box -- no Delta jars or extra packages needed.
Run: python example_3_15_csv.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_15")
    spark = _common.get_spark("Example 3-15", work_dir=work_dir)
    orders_df = _common.orders_df(spark)
    fmt = work_dir

    orders_df.write.mode("overwrite").option("header", "true").csv(f"{fmt}/orders-csv/")

    ORDERS_SCHEMA = _common.ORDERS_SCHEMA
    read_back = (
        spark.read
        .option("header", "true")
        .schema(ORDERS_SCHEMA)
        .option("mode", "FAILFAST")
        .csv(f"{fmt}/orders-csv/")
    )
    read_back.show(3)

    assert read_back.count() == orders_df.count()
    print("Example 3-15 OK")


if __name__ == "__main__":
    main()
