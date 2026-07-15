"""Learning Spark 3e -- Chapter 3, Example 3-6: Interpolation and mixed patterns.

Two ways to get a runtime value into a query: f-string interpolation (the value
is pasted into the query text) versus a parameterized query (Spark binds the
value safely -- no quoting, no injection). Prefer the parameterized form.

Runs on a plain table -- no Delta jars needed.
Run: python example_3_06_interpolation.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_06")
    spark = _common.get_spark("Example 3-6", work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark)

    region = "west"

    # f-string interpolation: convenient, but the value is pasted into the query
    interpolated = spark.sql(
        f"SELECT * FROM retail.orders WHERE store_region = '{region}'"
    )
    interpolated.show()

    # parameterized: Spark binds the value safely -- no quoting, no injection
    parameterized = spark.sql(
        "SELECT * FROM retail.orders WHERE store_region = :region",
        args={"region": region},
    )
    parameterized.show()

    assert interpolated.count() == parameterized.count()
    print("Example 3-6 OK: both forms returned", parameterized.count(), "rows")


if __name__ == "__main__":
    main()
