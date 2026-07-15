"""Learning Spark 3e -- Chapter 3, Example 3-2: Populating tables with append or
insert operations.

Three equivalent ways to get rows into retail.orders:
  1. append a DataFrame with .write.mode("append").saveAsTable(...)
  2. INSERT a literal row with SQL
  3. INSERT directly from existing Parquet files (no separate spark.read)

This example runs on a plain (default-provider) table, so no Delta jars are
needed. Run: python example_3_02_loading_data.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_02")
    spark = _common.get_spark("Example 3-2", work_dir=work_dir)

    # Start from an empty orders table (as created in Example 3-1).
    _common.reset_schema(spark)
    _common.seed_orders_table(spark, populate=False)

    # Stage some raw Parquet files for the INSERT ... SELECT form below.
    incoming_path = f"{work_dir}/orders-incoming"
    _common.incoming_df(spark).write.mode("overwrite").parquet(incoming_path)

    # (1) Append the DataFrame's rows to the existing table
    orders_df = _common.orders_df(spark)
    orders_df.write.mode("append").saveAsTable("retail.orders")

    # (2) Insert a single illustrative row
    spark.sql(
        """
        INSERT INTO retail.orders VALUES
            (1042, 'C001', 'west', TIMESTAMP '2026-07-02 10:30:00', 129.99, 'open')
        """
    )

    # (3) Insert directly from existing Parquet files -- no separate spark.read
    spark.sql(f"INSERT INTO retail.orders SELECT * FROM parquet.`{incoming_path}`")

    # 8 appended + 1 literal + 4 from parquet = 13 rows
    n = spark.table("retail.orders").count()
    print("retail.orders rows:", n)
    assert n == 13
    print("Example 3-2 OK")


if __name__ == "__main__":
    main()
