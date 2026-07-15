"""Learning Spark 3e -- Chapter 3, Example 3-5: There are many ways to read data
into memory with Spark.

The same query expressed as SQL and as the DataFrame DSL follows the same path
through the Spark SQL engine and yields the same result. Plus the three
interchangeable spellings for reading a whole table into a DataFrame.

Runs on a plain table -- no Delta jars needed.
Run: python example_3_05_reading_tables.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_05")
    spark = _common.get_spark("Example 3-5", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    # SQL form
    spark.sql(
        """
        SELECT order_id, customer_id, order_amount
        FROM retail.orders
        WHERE order_amount > 1000
        ORDER BY order_amount DESC
        """
    ).show(5)

    # DataFrame form -- same plan, same result
    from pyspark.sql.functions import col, desc

    (spark.table("retail.orders")
        .select("order_id", "customer_id", "order_amount")
        .where(col("order_amount") > 1000)
        .orderBy(desc("order_amount"))
        .show(5))

    # Three equivalent ways to read a table into a DataFrame -- pick any
    df1 = spark.sql("SELECT * FROM retail.orders")
    df2 = spark.table("retail.orders")
    df3 = spark.read.table("retail.orders")

    assert df1.count() == df2.count() == df3.count()
    print("Example 3-5 OK: all three spellings returned", df1.count(), "rows")


if __name__ == "__main__":
    main()
