"""Learning Spark 3e -- Chapter 3, Example 3-4: Creating session scoped, global
temporary, and permanent views.

Three view scopes:
  * TEMP VIEW              -- visible only to this SparkSession
  * GLOBAL TEMP VIEW       -- visible to every session in this application
                              (queried via the global_temp. prefix)
  * persistent VIEW        -- stored in the metastore alongside tables

The persistent view is named retail.high_value_orders_v to avoid colliding with
the high_value_orders *table* created by Example 3-3's CTAS.

Runs on a plain table -- no Delta jars needed.
Run: python example_3_04_views.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_04")
    spark = _common.get_spark("Example 3-4", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    # --- SQL forms ---------------------------------------------------------
    # Session-scoped temporary view: visible only to this SparkSession
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW shipped_orders
        AS SELECT * FROM retail.orders
        WHERE order_status = 'shipped'
        """
    )

    # Global temp views live in the reserved global_temp schema; the prefix is
    # required when you query them.
    spark.sql(
        """
        CREATE OR REPLACE GLOBAL TEMP VIEW high_value_orders_global
        AS SELECT * FROM retail.orders
        WHERE order_amount > 1000
        """
    )

    # A persistent view holds no data -- just the query -- and always reflects
    # the current table state.
    spark.sql(
        """
        CREATE OR REPLACE VIEW retail.high_value_orders_v
        AS SELECT order_id, customer_id, order_amount
        FROM retail.orders
        WHERE order_amount > 1000
        """
    )

    # --- equivalent DataFrame forms ---------------------------------------
    df_shipped = spark.table("retail.orders").where("order_status = 'shipped'")
    df_shipped.createOrReplaceTempView("shipped_orders")

    df_high = spark.table("retail.orders").where("order_amount > 1000")
    df_high.createOrReplaceGlobalTempView("high_value_orders_global")

    spark.table("global_temp.high_value_orders_global").show()
    spark.sql("SELECT * FROM retail.high_value_orders_v ORDER BY order_amount DESC").show()

    assert spark.table("shipped_orders").count() == 2
    assert spark.table("global_temp.high_value_orders_global").count() == 3
    assert spark.table("retail.high_value_orders_v").count() == 3
    print("Example 3-4 OK")


if __name__ == "__main__":
    main()
