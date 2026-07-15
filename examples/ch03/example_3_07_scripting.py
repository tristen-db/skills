"""Learning Spark 3e -- Chapter 3, Example 3-7: Python scripting vs SQL scripting.

Two ways to carry state and logic across statements:
  * Python: dynamic SQL flowing into DataFrame chaining, or exposing a DataFrame
    to SQL as a temp view and continuing in SQL.
  * SQL scripting: session variables (DECLARE/SET VARIABLE) and, on Spark 4.0+,
    a compound BEGIN...END block.

Runs on a plain table -- no Delta jars needed. SQL scripting requires
spark.sql.scripting.enabled=true on Apache Spark 4.0.
Run: python example_3_07_scripting.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_07")
    spark = _common.get_spark("Example 3-7", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    # --- Python: dynamic SQL flowing into DataFrame chaining ---------------
    from pyspark.sql.functions import sum as sum_

    status = "shipped"
    regional_totals = (
        spark.sql(f"SELECT * FROM retail.orders WHERE order_status = '{status}'")
        .groupBy("store_region")
        .agg(sum_("order_amount").alias("total_amount"))
    )

    # ...or expose a DataFrame to SQL as a temp view and keep writing SQL
    regional_totals.createOrReplaceTempView("staging")
    spark.sql(
        """
        SELECT s.store_region, s.total_amount
        FROM staging s
        ORDER BY s.total_amount DESC
        """
    ).show()

    # --- SQL scripting: session variables carry state between statements ---
    spark.sql("DECLARE OR REPLACE VARIABLE target_status STRING DEFAULT 'shipped'")
    spark.sql("SET VARIABLE target_status = 'shipped'")
    spark.sql(
        """
        SELECT store_region, SUM(order_amount) AS total_amount
        FROM retail.orders
        WHERE order_status = target_status
        GROUP BY store_region
        ORDER BY total_amount DESC
        """
    ).show()

    # Full SQL scripting (Spark 4.0+): a compound BEGIN...END block.
    spark.conf.set("spark.sql.scripting.enabled", "true")
    spark.sql(
        """
        BEGIN
          DECLARE cnt INT;
          SET cnt = (SELECT COUNT(*) FROM retail.orders WHERE order_status = 'shipped');
          SELECT cnt AS shipped_count;
        END
        """
    ).show()

    print("Example 3-7 OK")


if __name__ == "__main__":
    main()
