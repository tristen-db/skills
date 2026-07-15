"""Learning Spark 3e -- Chapter 3, Example 3-9: Using DELETE with open-format
types of tables to remove records.

DELETE FROM works on open table formats (Delta Lake, Iceberg) that keep a
transaction log. Always preview the predicate with a SELECT COUNT(*) first --
DELETE without a WHERE clause empties the table, and Spark will not warn you.

Requires Delta Lake (DELETE FROM needs an open table format).
Run: python example_3_09_delete.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_09")
    spark = _common.get_spark("Example 3-9", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    _common.seed_orders_table(spark, delta=True)
    # Anchor one clearly-old cancelled row to the wall clock so the example
    # always has something to delete regardless of when it is run.
    spark.sql(
        "INSERT INTO retail.orders VALUES "
        "(1099, 'C004', 'north', current_timestamp() - INTERVAL 400 DAYS, "
        "9.99, 'cancelled')"
    )

    predicate = (
        "order_status = 'cancelled' "
        "AND order_timestamp < current_date() - INTERVAL 30 DAYS"
    )

    # Preview first! Confirm the predicate matches only what you expect to lose.
    doomed = spark.sql(
        f"SELECT COUNT(*) AS doomed FROM retail.orders WHERE {predicate}"
    ).first().doomed
    print("rows matching the delete predicate:", doomed)
    assert doomed >= 1

    before = spark.table("retail.orders").count()
    spark.sql(f"DELETE FROM retail.orders WHERE {predicate}")
    after = spark.table("retail.orders").count()

    # The predicate now matches nothing, and exactly `doomed` rows were removed.
    still_matching = spark.sql(
        f"SELECT COUNT(*) AS n FROM retail.orders WHERE {predicate}"
    ).first().n
    print(f"rows before={before}, after={after}")
    assert still_matching == 0
    assert after == before - doomed
    print("Example 3-9 OK")


if __name__ == "__main__":
    _common.run_example(main)
