"""Learning Spark 3e -- Chapter 3, Example 3-11: How to manage MERGE-type
operations with traditional statements.

Before MERGE: a daily customer snapshot is applied as three separate statements
-- delete the old versions of everyone in the batch, insert the batch, then
delete anyone who vanished from the snapshot. Between any two statements a reader
sees a half-applied batch (no atomicity). Example 3-12 collapses this into one
MERGE.

Requires Delta Lake (DELETE FROM needs an open table format).
Run: python example_3_11_merge_by_hand.py [--work-dir DIR]
"""

import _common


def main():
    work_dir = _common.example_work_dir("3_11")
    spark = _common.get_spark("Example 3-11", delta=True, work_dir=work_dir)

    _common.reset_schema(spark)
    # Target starts with C001, C002, C003, C006.
    _common.seed_customers_table(
        spark, delta=True, rows=[r for r in _common.CUSTOMERS_ROWS
                                 if r[0] in ("C001", "C002", "C003", "C006")]
    )
    spark.sql(
        "CREATE OR REPLACE TABLE retail.customers_3steps "
        "USING DELTA AS SELECT * FROM retail.customers"
    )

    # The staging batch: C002 upgraded (changed), C007 new, C006 absent (delete).
    from datetime import date

    staging = spark.createDataFrame(
        [
            ("C001", "Amara Singh",  "amara@example.com", "gold",   date(2024, 1, 15)),
            ("C002", "Ben Okafor",   "ben@example.com",   "gold",   date(2024, 3, 22)),
            ("C003", "Carla Mendes", "carla@example.com", "bronze", date(2024, 6, 30)),
            ("C007", "Grace Liu",    "grace@example.com", "silver", date(2026, 6, 15)),
        ],
        _common.CUSTOMERS_SCHEMA,
    )
    staging.createOrReplaceTempView("staging_customers")

    # (1) drop the old versions of every customer in the source
    spark.sql(
        """
        DELETE FROM retail.customers_3steps
        WHERE customer_id IN (SELECT customer_id FROM staging_customers)
        """
    )

    # (2) insert the batch (existing + new customers)
    spark.sql(
        "INSERT INTO retail.customers_3steps SELECT * FROM staging_customers"
    )

    # (3) remove customers that vanished from the snapshot
    spark.sql(
        """
        DELETE FROM retail.customers_3steps
        WHERE customer_id NOT IN (SELECT customer_id FROM staging_customers)
        """
    )

    result = spark.table("retail.customers_3steps").orderBy("customer_id")
    result.show()
    ids = [r.customer_id for r in result.collect()]
    tiers = {r.customer_id: r.membership_tier for r in result.collect()}
    assert "C007" in ids and "C006" not in ids  # new added, vanished removed
    assert tiers["C002"] == "gold"               # existing row updated
    print("Example 3-11 OK: final customer set", ids)


if __name__ == "__main__":
    _common.run_example(main)
