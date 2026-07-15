"""Learning Spark 3e -- Chapter 3, Example 3-10: Using INSERT OVERWRITE for more
Spark native operations.

INSERT OVERWRITE atomically replaces every row in the target with the query
result. On an open format like Delta you can even overwrite a table with a
result computed FROM that same table (plain Parquet cannot -- you cannot read
the target while overwriting it). The DataFrame form
(.write.mode("overwrite").saveAsTable) has the same effect as the SQL.

Requires Delta Lake (the self-referential overwrite depends on it).
Run: python example_3_10_insert_overwrite.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_10")
    spark = _common.get_spark("Example 3-10", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark, delta=True)

    # A staging source standing in for "this run's recomputed output".
    spark.table("retail.orders").createOrReplaceTempView("staging_orders")

    # SQL: atomically replace every row in the table with the query result
    spark.sql("INSERT OVERWRITE retail.orders SELECT * FROM staging_orders")

    # DataFrame form: same effect as INSERT OVERWRITE
    (spark.table("staging_orders")
        .write.mode("overwrite").saveAsTable("retail.orders"))

    # Delta (unlike plain parquet) can overwrite a table with a result computed
    # FROM that same table, e.g. "keep only recent rows".
    spark.sql(
        """
        INSERT OVERWRITE retail.orders
        SELECT * FROM retail.orders WHERE order_timestamp >= DATE '2020-01-01'
        """
    )
    n = spark.table("retail.orders").count()
    print("self-referential overwrite OK; rows:", n)
    assert n == len(_common.ORDERS_ROWS)
    print("Example 3-10 OK")


if __name__ == "__main__":
    _common.run_example(main)
