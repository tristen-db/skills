"""Learning Spark 3e -- Chapter 3, Example 3-3: The classic CTAS statement often
used with Spark.

CREATE TABLE AS SELECT defines a table and fills it in a single operation --
here, the high-value orders (order_amount > 1000) carved out of retail.orders.

Requires Delta Lake (the new table is declared USING DELTA).
Run: python example_3_03_ctas.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_03")
    spark = _common.get_spark("Example 3-3", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark, delta=True)

    # CREATE TABLE AS SELECT: define and fill in one statement
    spark.sql(
        """
        CREATE TABLE retail.high_value_orders USING DELTA
        AS SELECT * FROM retail.orders WHERE order_amount > 1000
        """
    )

    hv = spark.table("retail.high_value_orders")
    hv.orderBy("order_amount").show()
    # orders 1001, 1004, 1007 exceed 1000 in the seed set
    assert sorted(r.order_id for r in hv.collect()) == [1001, 1004, 1007]
    print("Example 3-3 OK: high_value_orders rows:", hv.count())


if __name__ == "__main__":
    _common.run_example(main)
