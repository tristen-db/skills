"""Learning Spark 3e -- Chapter 3, Example 3-12: Using Spark's MERGE or mergeInto
functionality.

The three statements of Example 3-11 collapse into one atomic operation. Shown
two ways -- SQL MERGE INTO and the Spark-native DataFrame.mergeInto builder
(added in Spark 4.0, no Delta-specific imports needed) -- and verified to produce
the identical final state.

Requires Delta Lake (MERGE needs an open table format).
Run: python example_3_12_merge.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_12")
    spark = _common.get_spark("Example 3-12", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_customers_table(
        spark, delta=True, rows=[r for r in _common.CUSTOMERS_ROWS
                                 if r[0] in ("C001", "C002", "C003", "C006")]
    )
    # Two identical target copies so both forms can be compared fairly.
    spark.sql("CREATE OR REPLACE TABLE retail.customers_merge    USING DELTA AS SELECT * FROM retail.customers")
    spark.sql("CREATE OR REPLACE TABLE retail.customers_merge_py USING DELTA AS SELECT * FROM retail.customers")

    from datetime import date

    staging_customers = spark.createDataFrame(
        [
            ("C001", "Amara Singh",  "amara@example.com", "gold",   date(2024, 1, 15)),
            ("C002", "Ben Okafor",   "ben@example.com",   "gold",   date(2024, 3, 22)),
            ("C003", "Carla Mendes", "carla@example.com", "bronze", date(2024, 6, 30)),
            ("C007", "Grace Liu",    "grace@example.com", "silver", date(2026, 6, 15)),
        ],
        _common.CUSTOMERS_SCHEMA,
    )
    staging_customers.createOrReplaceTempView("staging_customers")

    # --- SQL MERGE ---------------------------------------------------------
    spark.sql(
        """
        MERGE INTO retail.customers_merge t
        USING staging_customers s
        ON t.customer_id = s.customer_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
        """
    )

    # --- DataFrame.mergeInto (Spark 4.0+, built into PySpark) --------------
    from pyspark.sql.functions import col

    (staging_customers.alias("s")
        .mergeInto(
            "retail.customers_merge_py",
            col("s.customer_id") == col("customers_merge_py.customer_id"),
        )
        .whenMatched().updateAll()
        .whenNotMatched().insertAll()
        .whenNotMatchedBySource().delete()
        .merge())

    spark.table("retail.customers_merge_py").orderBy("customer_id").show()

    # Both forms land on the identical final state.
    sql_rows = sorted(map(tuple, spark.table("retail.customers_merge").collect()))
    py_rows = sorted(map(tuple, spark.table("retail.customers_merge_py").collect()))
    assert sql_rows == py_rows, "SQL MERGE and mergeInto results differ!"
    ids = [r[0] for r in py_rows]
    tiers = {r[0]: r[3] for r in py_rows}
    assert "C007" in ids and "C006" not in ids
    assert tiers["C002"] == "gold"
    print("Example 3-12 OK: SQL MERGE == mergeInto, final set", ids)


if __name__ == "__main__":
    _common.run_example(main)
