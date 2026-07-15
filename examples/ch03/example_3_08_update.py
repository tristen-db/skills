"""Learning Spark 3e -- Chapter 3, Example 3-8: Using UPDATE for a column, set, or
specific record.

Two different operations that both get called "update":
  * a DataFrame transformation (withColumn) returns a NEW DataFrame and mutates
    nothing -- the table is untouched.
  * a SQL UPDATE changes rows in place, in the table itself.

Requires Delta Lake (in-place UPDATE needs an open table format).
Run: python example_3_08_update.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_08")
    spark = _common.get_spark("Example 3-8", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark, delta=True)
    # add the literal row Example 3-2 inserted, so id 1042 exists to update
    spark.sql(
        "INSERT INTO retail.orders VALUES "
        "(1042, 'C001', 'west', TIMESTAMP '2026-07-02 10:30:00', 129.99, 'open')"
    )

    # DataFrame "update": returns a NEW DataFrame; nothing is mutated
    from pyspark.sql.functions import col, when

    relabeled_df = spark.table("retail.orders").withColumn(
        "order_status",
        when(col("order_status") == "open", "in_progress").otherwise(col("order_status")),
    )
    relabeled_df.select("order_id", "order_status").show(5)

    # Table UPDATE: changes rows in place, in the table itself
    spark.sql(
        """
        UPDATE retail.orders
        SET order_status = 'shipped'
        WHERE order_id = 1042
        """
    )

    # 1042 is now shipped in the table; the DataFrame op left 'open' rows intact
    status = spark.sql(
        "SELECT order_status FROM retail.orders WHERE order_id = 1042"
    ).first().order_status
    open_rows = spark.table("retail.orders").where("order_status = 'open'").count()
    print("1042 status:", status, "| open rows still in table:", open_rows)
    assert status == "shipped"
    assert open_rows > 0  # withColumn did NOT modify the table
    print("Example 3-8 OK")


if __name__ == "__main__":
    _common.run_example(main)
